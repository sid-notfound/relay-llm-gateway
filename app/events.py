"""Request-event sink. db mode writes Postgres in-process. kafka mode publishes without blocking the response."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import UUID

from redis.asyncio import Redis

from app.config import Settings
from app.db import insert_log

logger = logging.getLogger("relay.events")

DROPPED_EVENTS_KEY = "relay:dropped_events"
PUBLISHED_EVENTS_KEY = "relay:published_events"


def event_payload(payload: dict[str, Any]) -> dict[str, Any]:
    created = payload.get("created_at") or datetime.now(timezone.utc)
    if isinstance(created, datetime):
        created_at = created.astimezone(timezone.utc).isoformat()
    else:
        created_at = str(created)
    request_id = payload.get("request_id")
    team_id = payload.get("team_id")
    return {
        "request_id": str(request_id) if request_id is not None else None,
        "team_id": str(team_id) if team_id is not None else None,
        "provider": payload.get("provider"),
        "model": payload.get("model"),
        "latency_ms": payload.get("latency_ms"),
        "prompt_tokens": payload.get("prompt_tokens"),
        "completion_tokens": payload.get("completion_tokens"),
        "total_tokens": payload.get("total_tokens"),
        "outcome": payload.get("outcome"),
        "status_code": payload.get("status_code"),
        "error": payload.get("error"),
        "failover": bool(payload.get("failover", False)),
        "attempts": payload.get("attempts") or [],
        "created_at": created_at,
    }


def decode_event(raw: Any) -> dict[str, Any]:
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        data = json.loads(raw)
    elif isinstance(raw, dict):
        data = raw
    else:
        raise ValueError("event is not JSON")
    if not isinstance(data, dict):
        raise ValueError("event JSON must be an object")
    request_id = data.get("request_id")
    if not request_id:
        raise ValueError("request_id is required")
    UUID(str(request_id))
    if not data.get("outcome"):
        raise ValueError("outcome is required")
    return data


class EventSink:
    def __init__(self, settings: Settings, pool, redis: Redis):
        self.settings = settings
        self.pool = pool
        self.redis = redis
        self.mode = (settings.event_sink or "db").strip().lower()
        if self.mode not in {"db", "kafka"}:
            self.mode = "db"
        self.producer = None
        self.dropped_events = 0
        self.published_events = 0
        self._tasks: set[asyncio.Task] = set()

    async def start(self) -> None:
        if self.mode != "kafka":
            return
        try:
            from aiokafka import AIOKafkaProducer
            from aiokafka.admin import AIOKafkaAdminClient, NewTopic
            from aiokafka.errors import TopicAlreadyExistsError

            admin = AIOKafkaAdminClient(bootstrap_servers=self.settings.kafka_bootstrap_servers)
            await admin.start()
            try:
                topics = [
                    NewTopic(self.settings.kafka_request_topic, num_partitions=3, replication_factor=1),
                    NewTopic(self.settings.kafka_dlq_topic, num_partitions=1, replication_factor=1),
                ]
                try:
                    await admin.create_topics(topics)
                except TopicAlreadyExistsError:
                    pass
                except Exception as exc:
                    if "already exists" not in str(exc).lower() and "TopicExists" not in type(exc).__name__:
                        logger.warning("kafka topic create: %s", exc)
            finally:
                await admin.close()

            producer = AIOKafkaProducer(
                bootstrap_servers=self.settings.kafka_bootstrap_servers,
                acks=1,
                linger_ms=0,
                request_timeout_ms=self.settings.kafka_request_timeout_ms,
                retry_backoff_ms=50,
            )
            await producer.start()
            self.producer = producer
        except Exception as exc:
            logger.warning("kafka producer unavailable at startup: %s", exc)
            self.producer = None

    async def stop(self) -> None:
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        if self.producer is not None:
            try:
                await self.producer.stop()
            except Exception:
                pass
            self.producer = None

    async def emit(self, payload: dict[str, Any]) -> None:
        event = event_payload(payload)
        if self.mode == "db":
            await insert_log(self.pool, event)
            return
        task = asyncio.create_task(self._publish(event))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _publish(self, event: dict[str, Any]) -> None:
        if self.producer is None:
            await self._drop()
            return
        key = event.get("team_id") or "unknown"
        try:
            await self.producer.send_and_wait(
                self.settings.kafka_request_topic,
                value=json.dumps(event).encode("utf-8"),
                key=str(key).encode("utf-8"),
            )
            self.published_events += 1
            try:
                await self.redis.incr(PUBLISHED_EVENTS_KEY)
            except Exception:
                pass
        except Exception as exc:
            logger.warning("kafka publish failed: %s", exc)
            await self._drop()

    async def _drop(self) -> None:
        self.dropped_events += 1
        try:
            await self.redis.incr(DROPPED_EVENTS_KEY)
        except Exception:
            pass

    async def dropped_count(self) -> int:
        try:
            value = await self.redis.get(DROPPED_EVENTS_KEY)
            if value is not None:
                return int(value)
        except Exception:
            pass
        return self.dropped_events

    async def kafka_ok(self) -> Optional[bool]:
        if self.mode != "kafka":
            return None
        if self.producer is None:
            return False
        try:
            await self.producer.client.fetch_all_metadata()
            return True
        except Exception:
            return False
