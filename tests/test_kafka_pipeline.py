import asyncio
import json
import socket
import uuid

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from app.config import get_settings
from app.consumer import handle_message
from app.db import connect_pool, insert_log_once
from app.events import EventSink, decode_event


def kafka_up(host: str = "localhost", port: int = 9092) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.5):
            return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(not kafka_up(), reason="Kafka is not running on localhost:9092")


async def test_consumer_writes_then_ignores_duplicate_request_id():
    settings = get_settings()
    pool = await connect_pool(settings)
    producer = AIOKafkaProducer(bootstrap_servers=settings.kafka_bootstrap_servers, acks=1)
    await producer.start()
    try:
        request_id = str(uuid.uuid4())
        team_id = str(uuid.uuid4())
        event = {
            "request_id": request_id,
            "team_id": team_id,
            "provider": "mock",
            "model": "mock-model",
            "latency_ms": 12.5,
            "prompt_tokens": 4,
            "completion_tokens": 3,
            "total_tokens": 7,
            "outcome": "success",
            "status_code": 200,
            "error": None,
            "failover": False,
            "attempts": [],
            "created_at": "2026-12-17T11:00:00+00:00",
        }
        first = await handle_message(pool, producer, settings, json.dumps(event).encode("utf-8"))
        second = await handle_message(pool, producer, settings, json.dumps(event).encode("utf-8"))
        assert first == "inserted"
        assert second == "duplicate"
        count = await pool.fetchval("SELECT COUNT(*) FROM request_logs WHERE request_id = $1", uuid.UUID(request_id))
        assert count == 1
    finally:
        await producer.stop()
        await pool.close()


async def test_bad_message_goes_to_dead_letter_topic():
    settings = get_settings()
    pool = await connect_pool(settings)
    producer = AIOKafkaProducer(bootstrap_servers=settings.kafka_bootstrap_servers, acks=1)
    consumer = AIOKafkaConsumer(
        settings.kafka_dlq_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=f"dlq-test-{uuid.uuid4().hex[:8]}",
        auto_offset_reset="latest",
        enable_auto_commit=False,
    )
    await producer.start()
    await consumer.start()
    try:
        await asyncio.sleep(1.0)
        status = await handle_message(pool, producer, settings, b"{not-json")
        assert status == "dlq"
        msg = await asyncio.wait_for(consumer.getone(), timeout=10)
        payload = json.loads(msg.value.decode("utf-8"))
        assert "error" in payload
        with pytest.raises(Exception):
            decode_event(b"{not-json")
    finally:
        await consumer.stop()
        await producer.stop()
        await pool.close()


async def test_kafka_down_counts_dropped_events(client):
    settings = get_settings()
    sink = EventSink(settings, client._transport.app.state.pool, client._transport.app.state.redis)
    sink.mode = "kafka"
    sink.producer = None
    before = await sink.dropped_count()
    await sink.emit(
        {
            "request_id": uuid.uuid4(),
            "team_id": uuid.uuid4(),
            "outcome": "success",
            "status_code": 200,
        }
    )
    await asyncio.sleep(0.2)
    after = await sink.dropped_count()
    assert after >= before + 1
    await insert_log_once(
        client._transport.app.state.pool,
        {
            "request_id": uuid.uuid4(),
            "outcome": "success",
        },
    )
