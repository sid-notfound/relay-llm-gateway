"""Idempotent hourly usage and provider-health rollups. Reruns overwrite the same hour."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg

USAGE_SQL = """
INSERT INTO hourly_team_usage (
    hour_start, team_id, requests, successes, errors, tokens, failovers
)
SELECT
    $1::timestamptz,
    team_id,
    COUNT(*)::int,
    COUNT(*) FILTER (WHERE outcome = 'success')::int,
    COUNT(*) FILTER (WHERE outcome <> 'success')::int,
    COALESCE(SUM(total_tokens), 0)::bigint,
    COUNT(*) FILTER (WHERE failover)::int
FROM request_logs
WHERE created_at >= $1 AND created_at < $2 AND team_id IS NOT NULL
GROUP BY team_id
ON CONFLICT (hour_start, team_id) DO UPDATE SET
    requests = EXCLUDED.requests,
    successes = EXCLUDED.successes,
    errors = EXCLUDED.errors,
    tokens = EXCLUDED.tokens,
    failovers = EXCLUDED.failovers
"""

HEALTH_SQL = """
INSERT INTO hourly_provider_health (
    hour_start, provider, requests, successes, errors, failovers, avg_latency_ms, p95_latency_ms
)
SELECT
    $1::timestamptz,
    provider,
    COUNT(*)::int,
    COUNT(*) FILTER (WHERE outcome = 'success')::int,
    COUNT(*) FILTER (WHERE outcome <> 'success')::int,
    COUNT(*) FILTER (WHERE failover)::int,
    COALESCE(AVG(latency_ms), 0),
    COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms), 0)
FROM request_logs
WHERE created_at >= $1 AND created_at < $2 AND provider IS NOT NULL
GROUP BY provider
ON CONFLICT (hour_start, provider) DO UPDATE SET
    requests = EXCLUDED.requests,
    successes = EXCLUDED.successes,
    errors = EXCLUDED.errors,
    failovers = EXCLUDED.failovers,
    avg_latency_ms = EXCLUDED.avg_latency_ms,
    p95_latency_ms = EXCLUDED.p95_latency_ms
"""

DELETE_STALE_USAGE = """
DELETE FROM hourly_team_usage
WHERE hour_start = $1
  AND team_id NOT IN (
      SELECT DISTINCT team_id FROM request_logs
      WHERE created_at >= $1 AND created_at < $2 AND team_id IS NOT NULL
  )
"""

DELETE_STALE_HEALTH = """
DELETE FROM hourly_provider_health
WHERE hour_start = $1
  AND provider NOT IN (
      SELECT DISTINCT provider FROM request_logs
      WHERE created_at >= $1 AND created_at < $2 AND provider IS NOT NULL
  )
"""


def hour_bounds(hour_start: datetime) -> tuple[datetime, datetime]:
    if hour_start.tzinfo is None:
        hour_start = hour_start.replace(tzinfo=timezone.utc)
    start = hour_start.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    return start, start + timedelta(hours=1)


async def rollup_hour(pool: asyncpg.Pool, hour_start: datetime) -> dict[str, Any]:
    start, end = hour_bounds(hour_start)
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(USAGE_SQL, start, end)
            await conn.execute(HEALTH_SQL, start, end)
            await conn.execute(DELETE_STALE_USAGE, start, end)
            await conn.execute(DELETE_STALE_HEALTH, start, end)
    return await quality_check(pool, start)


async def quality_check(pool: asyncpg.Pool, hour_start: datetime) -> dict[str, Any]:
    start, end = hour_bounds(hour_start)
    source = await pool.fetchrow(
        """
        SELECT
            COUNT(*) FILTER (WHERE team_id IS NOT NULL) AS team_requests,
            COUNT(*) FILTER (WHERE provider IS NOT NULL) AS provider_requests,
            COALESCE(SUM(total_tokens) FILTER (WHERE team_id IS NOT NULL), 0) AS tokens,
            COUNT(*) FILTER (WHERE team_id IS NOT NULL AND (total_tokens IS NOT NULL AND total_tokens < 0)) AS negative_tokens
        FROM request_logs
        WHERE created_at >= $1 AND created_at < $2
        """,
        start,
        end,
    )
    usage = await pool.fetchrow(
        """
        SELECT
            COALESCE(SUM(requests), 0) AS requests,
            COALESCE(SUM(tokens), 0) AS tokens,
            COALESCE(SUM(CASE WHEN requests < 0 OR tokens < 0 OR successes < 0 OR errors < 0 THEN 1 ELSE 0 END), 0) AS negatives
        FROM hourly_team_usage
        WHERE hour_start = $1
        """,
        start,
    )
    health = await pool.fetchrow(
        """
        SELECT
            COALESCE(SUM(requests), 0) AS requests,
            COALESCE(SUM(CASE WHEN requests < 0 OR successes < 0 OR errors < 0 THEN 1 ELSE 0 END), 0) AS negatives
        FROM hourly_provider_health
        WHERE hour_start = $1
        """,
        start,
    )
    checks = {
        "usage_requests_match_logs": int(usage["requests"]) == int(source["team_requests"]),
        "usage_tokens_match_logs": int(usage["tokens"]) == int(source["tokens"]),
        "provider_requests_match_logs": int(health["requests"]) == int(source["provider_requests"]),
        "no_negative_source_tokens": int(source["negative_tokens"]) == 0,
        "no_negative_rollup_counts": int(usage["negatives"]) == 0 and int(health["negatives"]) == 0,
    }
    ok = all(checks.values())
    return {
        "ok": ok,
        "hour_start": start.isoformat(),
        "hour_end": end.isoformat(),
        "source": {k: int(source[k]) for k in source.keys()},
        "usage_requests": int(usage["requests"]),
        "usage_tokens": int(usage["tokens"]),
        "provider_requests": int(health["requests"]),
        "checks": checks,
    }


async def rollup_range(pool: asyncpg.Pool, start: datetime, end: datetime) -> list[dict[str, Any]]:
    start, _ = hour_bounds(start)
    reports = []
    current = start
    while current < end:
        reports.append(await rollup_hour(pool, current))
        current += timedelta(hours=1)
    return reports
