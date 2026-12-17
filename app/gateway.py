import asyncio
import random
import time
from typing import Any, Optional
from uuid import UUID, uuid4

import httpx

from app.circuit import CircuitBreaker
from app.config import Settings
from app.providers import ProviderResult, RuntimeControls, estimate_tokens


class Gateway:
    def __init__(
        self,
        settings: Settings,
        providers: dict[str, Any],
        breaker: CircuitBreaker,
        runtime: RuntimeControls,
        http: httpx.AsyncClient,
    ):
        self.settings = settings
        self.providers = providers
        self.breaker = breaker
        self.runtime = runtime
        self.http = http

    def provider_order(self) -> list[str]:
        return [name for name in self.settings.resolved_provider_order() if name in self.providers]

    async def complete(self, payload: dict[str, Any]) -> dict[str, Any]:
        started = time.perf_counter()
        attempts: list[dict[str, Any]] = []
        last: Optional[ProviderResult] = None
        used_provider: Optional[str] = None
        failover = False
        order = self.provider_order()

        for index, name in enumerate(order):
            if name in self.runtime.disabled_providers:
                attempts.append({"provider": name, "skipped": "disabled"})
                failover = True
                continue
            allowed = await self.breaker.allow(name)
            if not allowed:
                attempts.append({"provider": name, "skipped": "circuit_open"})
                failover = True
                continue

            result = await self._call_with_retries(name, payload, attempts)
            last = result
            if result.ok:
                used_provider = name
                if index > 0:
                    failover = True
                break
            failover = True if index < len(order) - 1 else failover
            # Bad requests are not retried on this provider. Still try the next
            # provider only when the failure looks like the provider, not the client.
            if result.status_code == 400:
                break

        latency_ms = (time.perf_counter() - started) * 1000
        if last and last.ok:
            return {
                "ok": True,
                "status_code": 200,
                "body": last.body,
                "provider": used_provider,
                "latency_ms": latency_ms,
                "prompt_tokens": last.prompt_tokens,
                "completion_tokens": last.completion_tokens,
                "total_tokens": last.total_tokens,
                "model": last.model,
                "failover": failover,
                "attempts": attempts,
                "error": None,
            }

        status = last.status_code if last else 503
        error = last.error if last else "no providers available"
        body = last.body if last else {"error": {"message": error, "type": "provider_unavailable"}}
        last_attempted = None
        for item in reversed(attempts):
            if item.get("provider") and "attempt" in item:
                last_attempted = item["provider"]
                break
        return {
            "ok": False,
            "status_code": status if status >= 400 else 502,
            "body": body if isinstance(body, dict) else {"error": {"message": str(body)}},
            "provider": used_provider or last_attempted,
            "latency_ms": latency_ms,
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
            "model": last.model if last else None,
            "failover": failover or len(attempts) > 1,
            "attempts": attempts,
            "error": error,
        }

    async def _call_with_retries(
        self, name: str, payload: dict[str, Any], attempts: list[dict[str, Any]]
    ) -> ProviderResult:
        provider = self.providers[name]
        last: Optional[ProviderResult] = None
        retries = self.settings.max_retries
        for attempt in range(retries + 1):
            result = await provider.complete(self.http, payload, self.settings.provider_timeout_s)
            attempts.append(
                {
                    "provider": name,
                    "attempt": attempt + 1,
                    "status_code": result.status_code,
                    "ok": result.ok,
                    "retryable": result.retryable,
                    "latency_ms": round(result.latency_ms, 2),
                    "error": result.error,
                }
            )
            last = result
            if result.ok:
                await self.breaker.record_success(name)
                return result
            if not result.retryable:
                # Client/provider hard errors still count as a provider failure
                # only when the status is not a caller mistake.
                if result.status_code != 400:
                    await self.breaker.record_failure(name)
                else:
                    await self.breaker.record_success(name)
                return result
            if attempt < retries:
                delay = self.settings.retry_backoff_s * (2**attempt)
                delay += random.random() * 0.05
                await asyncio.sleep(delay)
        assert last is not None
        await self.breaker.record_failure(name)
        return last


def new_request_id() -> UUID:
    return uuid4()


def budget_estimate(payload: dict[str, Any]) -> int:
    return estimate_tokens(payload)
