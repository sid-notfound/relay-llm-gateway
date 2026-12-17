import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Optional
from uuid import UUID, uuid4

import httpx
from fastapi import FastAPI, Header, Request
from fastapi.responses import HTMLResponse, JSONResponse
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.budget import BudgetStore
from app.circuit import CircuitBreaker
from app.config import get_settings
from app.db import (
    connect_pool,
    dashboard_stats,
    get_team_by_key,
    upsert_team,
)
from app.events import EventSink
from app.gateway import Gateway, budget_estimate
from app.providers import RuntimeControls, build_providers
from app.rate_limit import RateLimiter

DASHBOARD_HTML = Path(__file__).with_name("dashboard.html").read_text(encoding="utf-8")


def error_body(message: str, err_type: str, code: str) -> dict[str, Any]:
    return {"error": {"message": message, "type": err_type, "code": code}}


def extract_bearer(authorization: Optional[str]) -> Optional[str]:
    if not authorization:
        return None
    parts = authorization.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        return None
    return parts[1].strip()


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    pool = await connect_pool(settings)
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    runtime = RuntimeControls()
    providers = build_providers(settings, runtime)
    breaker = CircuitBreaker(settings.circuit_failure_threshold, settings.circuit_cooldown_s)
    http = httpx.AsyncClient()
    gateway = Gateway(settings, providers, breaker, runtime, http)
    limiter = RateLimiter(redis)
    budget = BudgetStore(redis)
    events = EventSink(settings, pool, redis)
    await events.start()

    if settings.relay_demo_api_key:
        await upsert_team(
            pool,
            team_id=uuid4(),
            name=settings.relay_demo_team,
            api_key=settings.relay_demo_api_key,
            daily_token_budget=settings.default_daily_token_budget,
            rate_limit_rpm=settings.default_rate_limit_rpm,
        )

    app.state.settings = settings
    app.state.pool = pool
    app.state.redis = redis
    app.state.runtime = runtime
    app.state.providers = providers
    app.state.breaker = breaker
    app.state.http = http
    app.state.gateway = gateway
    app.state.limiter = limiter
    app.state.budget = budget
    app.state.events = events
    app.state.started_at = time.time()
    yield
    await events.stop()
    await http.aclose()
    await redis.aclose()
    await pool.close()


app = FastAPI(title="Relay LLM Gateway", version="0.1.0", lifespan=lifespan)


def require_admin(request: Request, x_admin_token: Optional[str]) -> Optional[JSONResponse]:
    expected = request.app.state.settings.relay_admin_token
    if not expected or x_admin_token != expected:
        return JSONResponse(status_code=401, content=error_body("admin token required", "auth_error", "unauthorized"))
    return None


@app.get("/health")
async def health(request: Request):
    postgres_ok = False
    redis_ok = False
    try:
        await request.app.state.pool.fetchval("SELECT 1")
        postgres_ok = True
    except Exception:
        postgres_ok = False
    redis_ok = await request.app.state.limiter.ping()
    status = "ok" if postgres_ok and redis_ok else "degraded"
    code = 200 if status == "ok" else 503
    return JSONResponse(
        status_code=code,
        content={
            "status": status,
            "postgres": postgres_ok,
            "redis": redis_ok,
            "providers": request.app.state.gateway.provider_order(),
        },
    )


@app.get("/metrics")
async def metrics(request: Request):
    stats = await dashboard_stats(request.app.state.pool)
    return {
        "uptime_s": round(time.time() - request.app.state.started_at, 1),
        "providers": request.app.state.gateway.provider_order(),
        "circuits": request.app.state.breaker.snapshot(),
        "disabled_providers": sorted(request.app.state.runtime.disabled_providers),
        "mock": {
            "latency_ms": request.app.state.runtime.mock.latency_ms,
            "fail_rate": request.app.state.runtime.mock.fail_rate,
            "fail_status": request.app.state.runtime.mock.fail_status,
            "slow_ms": request.app.state.runtime.mock.slow_ms,
            "force_fail": request.app.state.runtime.mock.force_fail,
            "enabled": request.app.state.runtime.mock.enabled,
        },
        "logs": stats["totals"],
        "event_sink": request.app.state.settings.event_sink,
        "dropped_events": await request.app.state.events.dropped_count(),
        "kafka": await request.app.state.events.kafka_ok(),
    }


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard():
    return DASHBOARD_HTML


@app.get("/dashboard/data")
async def dashboard_data(request: Request):
    return await dashboard_stats(request.app.state.pool)


@app.post("/internal/mock")
async def configure_mock(request: Request, x_admin_token: Optional[str] = Header(default=None)):
    denied = require_admin(request, x_admin_token)
    if denied:
        return denied
    payload = await request.json()
    target = payload.get("target", "mock")
    control = request.app.state.runtime.mock if target == "mock" else request.app.state.runtime.mock_backup
    for field in ("latency_ms", "fail_rate", "fail_status", "slow_ms", "enabled", "force_fail"):
        if field in payload:
            setattr(control, field, payload[field])
    return {"ok": True, "target": target, "control": control.__dict__}


@app.post("/internal/providers")
async def configure_providers(request: Request, x_admin_token: Optional[str] = Header(default=None)):
    denied = require_admin(request, x_admin_token)
    if denied:
        return denied
    payload = await request.json()
    disabled = set(payload.get("disabled") or [])
    request.app.state.runtime.disabled_providers = disabled
    return {"ok": True, "disabled": sorted(disabled), "order": request.app.state.gateway.provider_order()}


@app.post("/internal/teams")
async def create_team(request: Request, x_admin_token: Optional[str] = Header(default=None)):
    denied = require_admin(request, x_admin_token)
    if denied:
        return denied
    payload = await request.json()
    name = payload["name"]
    api_key = payload["api_key"]
    settings = request.app.state.settings
    await upsert_team(
        request.app.state.pool,
        team_id=uuid4(),
        name=name,
        api_key=api_key,
        daily_token_budget=int(payload.get("daily_token_budget", settings.default_daily_token_budget)),
        rate_limit_rpm=int(payload.get("rate_limit_rpm", settings.default_rate_limit_rpm)),
    )
    return {"ok": True, "name": name}


@app.post("/mock/v1/chat/completions")
async def direct_mock(request: Request, authorization: Optional[str] = Header(default=None)):
    """Direct mock call used by the benchmark to measure gateway overhead."""
    api_key = extract_bearer(authorization)
    if not api_key:
        return JSONResponse(status_code=401, content=error_body("missing API key", "auth_error", "unauthorized"))
    team = await get_team_by_key(request.app.state.pool, api_key)
    if team is None:
        return JSONResponse(status_code=401, content=error_body("invalid API key", "auth_error", "unauthorized"))
    payload = await request.json()
    provider = request.app.state.providers.get("mock")
    if provider is None:
        return JSONResponse(status_code=503, content=error_body("mock provider disabled", "config_error", "mock_disabled"))
    result = await provider.complete(request.app.state.http, payload, request.app.state.settings.provider_timeout_s)
    return JSONResponse(status_code=result.status_code, content=result.body)


@app.post("/v1/chat/completions")
async def chat_completions(
    request: Request,
    authorization: Optional[str] = Header(default=None),
):
    request_id = uuid4()
    started = time.perf_counter()
    settings = request.app.state.settings
    pool = request.app.state.pool

    async def log(**kwargs):
        payload = {
            "request_id": request_id,
            "latency_ms": (time.perf_counter() - started) * 1000,
            **kwargs,
        }
        try:
            await request.app.state.events.emit(payload)
        except Exception:
            pass

    api_key = extract_bearer(authorization)
    if not api_key:
        await log(outcome="unauthorized", status_code=401, error="missing API key")
        return JSONResponse(
            status_code=401,
            content=error_body("missing API key", "auth_error", "unauthorized"),
            headers={"X-Request-Id": str(request_id)},
        )

    team = await get_team_by_key(pool, api_key)
    if team is None:
        await log(outcome="unauthorized", status_code=401, error="invalid API key")
        return JSONResponse(
            status_code=401,
            content=error_body("invalid API key", "auth_error", "unauthorized"),
            headers={"X-Request-Id": str(request_id)},
        )

    try:
        body = await request.json()
    except Exception:
        await log(team_id=team["id"], outcome="bad_request", status_code=400, error="invalid JSON")
        return JSONResponse(
            status_code=400,
            content=error_body("invalid JSON body", "invalid_request_error", "bad_request"),
            headers={"X-Request-Id": str(request_id)},
        )

    if body.get("stream"):
        await log(team_id=team["id"], outcome="bad_request", status_code=400, error="streaming not supported")
        return JSONResponse(
            status_code=400,
            content=error_body("streaming is not supported", "invalid_request_error", "stream_unsupported"),
            headers={"X-Request-Id": str(request_id)},
        )

    messages = body.get("messages")
    if not isinstance(messages, list) or not messages:
        await log(team_id=team["id"], outcome="bad_request", status_code=400, error="messages required")
        return JSONResponse(
            status_code=400,
            content=error_body("messages must be a non-empty list", "invalid_request_error", "bad_request"),
            headers={"X-Request-Id": str(request_id)},
        )

    try:
        allowed, remaining = await request.app.state.limiter.allow(str(team["id"]), int(team["rate_limit_rpm"]))
    except RedisError:
        await log(team_id=team["id"], outcome="redis_unavailable", status_code=503, error="redis unavailable")
        return JSONResponse(
            status_code=503,
            content=error_body("rate limiter unavailable", "server_error", "redis_unavailable"),
            headers={"X-Request-Id": str(request_id)},
        )

    if not allowed:
        await log(team_id=team["id"], outcome="rate_limited", status_code=429, error="rate limit exceeded")
        return JSONResponse(
            status_code=429,
            content=error_body("rate limit exceeded", "rate_limit_error", "rate_limited"),
            headers={"X-Request-Id": str(request_id), "X-RateLimit-Remaining": str(max(0, int(remaining)))},
        )

    estimate = budget_estimate(body)
    try:
        reservation = await request.app.state.budget.reserve(team["id"], estimate, int(team["daily_token_budget"]))
    except RedisError:
        await log(team_id=team["id"], outcome="redis_unavailable", status_code=503, error="redis unavailable")
        return JSONResponse(
            status_code=503,
            content=error_body("budget store unavailable", "server_error", "redis_unavailable"),
            headers={"X-Request-Id": str(request_id)},
        )
    if not reservation["ok"]:
        await log(team_id=team["id"], outcome="budget_exceeded", status_code=429, error="daily token budget exceeded")
        return JSONResponse(
            status_code=429,
            content=error_body("daily token budget exceeded", "budget_error", "budget_exceeded"),
            headers={"X-Request-Id": str(request_id)},
        )

    result = await request.app.state.gateway.complete(body)
    if result["ok"]:
        await request.app.state.budget.settle(team["id"], estimate, int(result["total_tokens"] or 0))
        outcome = "success"
    else:
        await request.app.state.budget.refund(team["id"], estimate)
        outcome = "provider_error"

    await log(
        team_id=team["id"],
        provider=result.get("provider"),
        model=result.get("model"),
        prompt_tokens=result.get("prompt_tokens"),
        completion_tokens=result.get("completion_tokens"),
        total_tokens=result.get("total_tokens"),
        outcome=outcome,
        status_code=result["status_code"],
        error=result.get("error"),
        failover=result.get("failover", False),
        attempts=result.get("attempts"),
        latency_ms=result.get("latency_ms"),
    )

    headers = {
        "X-Request-Id": str(request_id),
        "X-Relay-Provider": str(result.get("provider") or ""),
        "X-Relay-Failover": "1" if result.get("failover") else "0",
        "X-RateLimit-Remaining": str(max(0, int(remaining))),
    }
    return JSONResponse(status_code=result["status_code"], content=result["body"], headers=headers)


@app.get("/v1/requests/{request_id}")
async def get_request_log(request_id: UUID, request: Request, authorization: Optional[str] = Header(default=None)):
    api_key = extract_bearer(authorization)
    if not api_key:
        return JSONResponse(status_code=401, content=error_body("missing API key", "auth_error", "unauthorized"))
    team = await get_team_by_key(request.app.state.pool, api_key)
    if team is None:
        return JSONResponse(status_code=401, content=error_body("invalid API key", "auth_error", "unauthorized"))
    row = await request.app.state.pool.fetchrow(
        "SELECT * FROM request_logs WHERE request_id = $1 AND team_id = $2",
        request_id,
        team["id"],
    )
    if row is None:
        return JSONResponse(status_code=404, content=error_body("request not found", "not_found", "not_found"))
    data = dict(row)
    data["request_id"] = str(data["request_id"])
    data["team_id"] = str(data["team_id"]) if data["team_id"] else None
    data["created_at"] = data["created_at"].isoformat()
    attempts = data.get("attempts")
    if isinstance(attempts, str):
        import json

        data["attempts"] = json.loads(attempts)
    return data
