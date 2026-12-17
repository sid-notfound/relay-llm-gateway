import hashlib
import json
from datetime import date, datetime, timezone
from typing import Any, Optional
from uuid import UUID

import asyncpg

from app.config import Settings

SCHEMA = """
CREATE TABLE IF NOT EXISTS teams (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    api_key_hash TEXT NOT NULL UNIQUE,
    daily_token_budget INTEGER NOT NULL,
    rate_limit_rpm INTEGER NOT NULL,
    tokens_used_today INTEGER NOT NULL DEFAULT 0,
    budget_day DATE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS request_logs (
    id BIGSERIAL PRIMARY KEY,
    request_id UUID NOT NULL,
    team_id UUID,
    provider TEXT,
    model TEXT,
    latency_ms DOUBLE PRECISION,
    prompt_tokens INTEGER,
    completion_tokens INTEGER,
    total_tokens INTEGER,
    outcome TEXT NOT NULL,
    status_code INTEGER,
    error TEXT,
    failover BOOLEAN NOT NULL DEFAULT FALSE,
    attempts JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_request_logs_created_at ON request_logs (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_request_logs_request_id ON request_logs (request_id);
CREATE INDEX IF NOT EXISTS idx_request_logs_team_id ON request_logs (team_id);

CREATE TABLE IF NOT EXISTS hourly_team_usage (
    hour_start TIMESTAMPTZ NOT NULL,
    team_id UUID NOT NULL,
    requests INTEGER NOT NULL,
    successes INTEGER NOT NULL,
    errors INTEGER NOT NULL,
    tokens BIGINT NOT NULL,
    failovers INTEGER NOT NULL,
    PRIMARY KEY (hour_start, team_id)
);

CREATE TABLE IF NOT EXISTS hourly_provider_health (
    hour_start TIMESTAMPTZ NOT NULL,
    provider TEXT NOT NULL,
    requests INTEGER NOT NULL,
    successes INTEGER NOT NULL,
    errors INTEGER NOT NULL,
    failovers INTEGER NOT NULL,
    avg_latency_ms DOUBLE PRECISION NOT NULL,
    p95_latency_ms DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (hour_start, provider)
);
"""

SCHEMA_DEDUPE = """
DELETE FROM request_logs a
USING request_logs b
WHERE a.request_id = b.request_id AND a.id > b.id;

CREATE UNIQUE INDEX IF NOT EXISTS uq_request_logs_request_id ON request_logs (request_id);
"""


def hash_api_key(api_key: str) -> str:
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()


def _normalize_dsn(url: str) -> str:
    if url.startswith("postgres://"):
        return "postgresql://" + url[len("postgres://") :]
    return url


async def connect_pool(settings: Settings) -> asyncpg.Pool:
    dsn = _normalize_dsn(settings.database_url)
    ssl = "require" in dsn or "neon.tech" in dsn
    kwargs: dict[str, Any] = {"min_size": 1, "max_size": 10}
    if ssl:
        kwargs["ssl"] = True
        dsn = dsn.replace("?sslmode=require", "").replace("&sslmode=require", "")
    pool = await asyncpg.create_pool(dsn=dsn, **kwargs)
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA)
        await conn.execute(SCHEMA_DEDUPE)
    return pool


async def upsert_team(
    pool: asyncpg.Pool,
    *,
    team_id: UUID,
    name: str,
    api_key: str,
    daily_token_budget: int,
    rate_limit_rpm: int,
) -> None:
    today = date.today()
    await pool.execute(
        """
        INSERT INTO teams (id, name, api_key_hash, daily_token_budget, rate_limit_rpm, tokens_used_today, budget_day)
        VALUES ($1, $2, $3, $4, $5, 0, $6)
        ON CONFLICT (name) DO UPDATE SET
            api_key_hash = EXCLUDED.api_key_hash,
            daily_token_budget = EXCLUDED.daily_token_budget,
            rate_limit_rpm = EXCLUDED.rate_limit_rpm
        """,
        team_id,
        name,
        hash_api_key(api_key),
        daily_token_budget,
        rate_limit_rpm,
        today,
    )


async def get_team_by_key(pool: asyncpg.Pool, api_key: str) -> Optional[asyncpg.Record]:
    return await pool.fetchrow(
        "SELECT * FROM teams WHERE api_key_hash = $1",
        hash_api_key(api_key),
    )


async def reserve_budget(pool: asyncpg.Pool, team_id: UUID, estimate: int) -> dict[str, Any]:
    today = date.today()
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                "SELECT daily_token_budget, tokens_used_today, budget_day FROM teams WHERE id = $1 FOR UPDATE",
                team_id,
            )
            if row is None:
                return {"ok": False, "reason": "unknown_team"}
            used = row["tokens_used_today"]
            if row["budget_day"] != today:
                used = 0
            if used + estimate > row["daily_token_budget"]:
                if row["budget_day"] != today:
                    await conn.execute(
                        "UPDATE teams SET tokens_used_today = 0, budget_day = $2 WHERE id = $1",
                        team_id,
                        today,
                    )
                return {
                    "ok": False,
                    "reason": "budget_exceeded",
                    "used": used,
                    "budget": row["daily_token_budget"],
                }
            new_used = used + estimate
            await conn.execute(
                "UPDATE teams SET tokens_used_today = $2, budget_day = $3 WHERE id = $1",
                team_id,
                new_used,
                today,
            )
            return {
                "ok": True,
                "used": new_used,
                "budget": row["daily_token_budget"],
                "reserved": estimate,
            }


async def settle_budget(pool: asyncpg.Pool, team_id: UUID, reserved: int, actual: int) -> None:
    delta = actual - reserved
    if delta == 0:
        return
    await pool.execute(
        """
        UPDATE teams
        SET tokens_used_today = GREATEST(0, tokens_used_today + $2)
        WHERE id = $1
        """,
        team_id,
        delta,
    )


async def refund_budget(pool: asyncpg.Pool, team_id: UUID, reserved: int) -> None:
    await settle_budget(pool, team_id, reserved, 0)


def _as_uuid(value: Any) -> Any:
    if value is None or isinstance(value, UUID):
        return value
    return UUID(str(value))


def _created_at(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


async def insert_log(pool: asyncpg.Pool, payload: dict[str, Any]) -> None:
    await insert_log_once(pool, payload, ignore_duplicate=False)


async def insert_log_once(pool: asyncpg.Pool, payload: dict[str, Any], ignore_duplicate: bool = True) -> bool:
    created_at = _created_at(payload.get("created_at"))
    sql = """
        INSERT INTO request_logs (
            request_id, team_id, provider, model, latency_ms,
            prompt_tokens, completion_tokens, total_tokens,
            outcome, status_code, error, failover, attempts, created_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb, COALESCE($14, NOW()))
    """
    if ignore_duplicate:
        sql += " ON CONFLICT (request_id) DO NOTHING"
    result = await pool.execute(
        sql,
        _as_uuid(payload.get("request_id")),
        _as_uuid(payload.get("team_id")),
        payload.get("provider"),
        payload.get("model"),
        payload.get("latency_ms"),
        payload.get("prompt_tokens"),
        payload.get("completion_tokens"),
        payload.get("total_tokens"),
        payload.get("outcome"),
        payload.get("status_code"),
        payload.get("error"),
        payload.get("failover", False),
        json.dumps(payload.get("attempts") or []),
        created_at,
    )
    # asyncpg returns 'INSERT 0 1' or 'INSERT 0 0'
    return result.endswith("1")


async def fetch_log_by_request_id(pool: asyncpg.Pool, request_id: UUID) -> Optional[asyncpg.Record]:
    return await pool.fetchrow(
        "SELECT * FROM request_logs WHERE request_id = $1 ORDER BY id DESC LIMIT 1",
        request_id,
    )


async def dashboard_stats(pool: asyncpg.Pool) -> dict[str, Any]:
    totals = await pool.fetchrow(
        """
        SELECT
            COUNT(*) AS requests,
            COUNT(*) FILTER (WHERE outcome = 'success') AS successes,
            COUNT(*) FILTER (WHERE failover) AS failovers,
            COALESCE(AVG(latency_ms) FILTER (WHERE outcome = 'success'), 0) AS avg_latency_ms,
            COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms)
                FILTER (WHERE outcome = 'success'), 0) AS p50_latency_ms,
            COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)
                FILTER (WHERE outcome = 'success'), 0) AS p95_latency_ms
        FROM request_logs
        """
    )
    by_provider = await pool.fetch(
        """
        SELECT
            COALESCE(provider, 'none') AS provider,
            COUNT(*) AS requests,
            COUNT(*) FILTER (WHERE outcome = 'success') AS successes,
            COUNT(*) FILTER (WHERE outcome <> 'success') AS errors,
            COALESCE(AVG(latency_ms), 0) AS avg_latency_ms
        FROM request_logs
        GROUP BY 1
        ORDER BY requests DESC
        """
    )
    by_outcome = await pool.fetch(
        """
        SELECT outcome, COUNT(*) AS count
        FROM request_logs
        GROUP BY outcome
        ORDER BY count DESC
        """
    )
    timeline = await pool.fetch(
        """
        SELECT date_trunc('minute', created_at) AS minute,
               COUNT(*) AS requests,
               COUNT(*) FILTER (WHERE outcome = 'success') AS successes
        FROM request_logs
        WHERE created_at > NOW() - INTERVAL '60 minutes'
        GROUP BY 1
        ORDER BY 1
        """
    )
    recent = await pool.fetch(
        """
        SELECT request_id, provider, outcome, latency_ms, total_tokens, failover, created_at
        FROM request_logs
        ORDER BY created_at DESC
        LIMIT 25
        """
    )
    return {
        "totals": dict(totals) if totals else {},
        "by_provider": [dict(r) for r in by_provider],
        "by_outcome": [dict(r) for r in by_outcome],
        "timeline": [
            {
                "minute": r["minute"].isoformat() if isinstance(r["minute"], datetime) else str(r["minute"]),
                "requests": r["requests"],
                "successes": r["successes"],
            }
            for r in timeline
        ],
        "recent": [
            {
                "request_id": str(r["request_id"]),
                "provider": r["provider"],
                "outcome": r["outcome"],
                "latency_ms": r["latency_ms"],
                "total_tokens": r["total_tokens"],
                "failover": r["failover"],
                "created_at": r["created_at"].isoformat()
                if isinstance(r["created_at"], datetime)
                else str(r["created_at"]),
            }
            for r in recent
        ],
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
