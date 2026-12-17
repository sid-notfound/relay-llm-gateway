"""Consume relay.requests, write Postgres, commit offsets only after the write."""

from __future__ import annotations

import asyncio
import json
import logging
import signal
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import TopicPartition

from app.config import get_settings
from app.db import connect_pool, insert_log_once
from app.events import decode_event

logger = logging.getLogger("relay.consumer")


async def consumer_lag(bootstrap: str, topic: str, group_id: str) -> dict[str, Any]:
    """Read committed offsets through the admin client so this does not join the live group."""
    from aiokafka.admin import AIOKafkaAdminClient

    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    probe = AIOKafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    await admin.start()
    await probe.start()
    try:
        partitions_meta = probe.partitions_for_topic(topic)
        if not partitions_meta:
            await probe._client.force_metadata_update()
            partitions_meta = probe.partitions_for_topic(topic)
        if not partitions_meta:
            return {"topic": topic, "group_id": group_id, "lag": 0, "partitions": []}
        partitions = [TopicPartition(topic, p) for p in sorted(partitions_meta)]
        probe.assign(partitions)
        end_offsets = await probe.end_offsets(partitions)
        beginning = await probe.beginning_offsets(partitions)
        committed_map = await admin.list_consumer_group_offsets(group_id)
        rows = []
        lag = 0
        for tp in partitions:
            meta = committed_map.get(tp)
            committed = int(meta.offset) if meta is not None and meta.offset >= 0 else None
            end = int(end_offsets.get(tp, 0))
            start = int(beginning.get(tp, 0))
            current = committed if committed is not None else start
            part_lag = max(0, end - current)
            lag += part_lag
            rows.append(
                {
                    "partition": tp.partition,
                    "committed": committed,
                    "end": end,
                    "lag": part_lag,
                }
            )
        return {"topic": topic, "group_id": group_id, "lag": lag, "partitions": rows}
    finally:
        try:
            await probe.stop()
        except Exception:
            pass
        try:
            await admin.close()
        except Exception:
            pass


async def handle_message(pool, producer: AIOKafkaProducer, settings, raw: bytes | None) -> str:
    try:
        event = decode_event(raw)
    except Exception as exc:
        await producer.send_and_wait(
            settings.kafka_dlq_topic,
            value=json.dumps(
                {
                    "error": str(exc),
                    "payload": raw.decode("utf-8", errors="replace") if raw else None,
                }
            ).encode("utf-8"),
        )
        return "dlq"
    inserted = await insert_log_once(pool, event)
    return "inserted" if inserted else "duplicate"


async def run_consumer() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = get_settings()
    pool = await connect_pool(settings)
    consumer = AIOKafkaConsumer(
        settings.kafka_request_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_consumer_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: v,
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        acks=1,
        request_timeout_ms=settings.kafka_request_timeout_ms,
    )
    stop = asyncio.Event()

    def _stop(*_args):
        stop.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _stop)
        except NotImplementedError:
            pass

    await consumer.start()
    await producer.start()
    logger.info("consuming %s as %s", settings.kafka_request_topic, settings.kafka_consumer_group)
    try:
        while not stop.is_set():
            batch = await consumer.getmany(timeout_ms=500, max_records=50)
            for tp, messages in batch.items():
                for msg in messages:
                    try:
                        await handle_message(pool, producer, settings, msg.value)
                    except Exception:
                        logger.exception("write failed; offset left uncommitted")
                        raise
                    await consumer.commit({TopicPartition(msg.topic, msg.partition): msg.offset + 1})
    finally:
        await consumer.stop()
        await producer.stop()
        await pool.close()


def main() -> None:
    asyncio.run(run_consumer())


if __name__ == "__main__":
    main()
