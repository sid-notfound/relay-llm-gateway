import asyncio
import random
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Optional

import httpx

from app.config import Settings

RETRYABLE_STATUSES = {429, 500, 502, 503, 504}


@dataclass
class ProviderResult:
    ok: bool
    status_code: int
    body: dict[str, Any]
    latency_ms: float
    retryable: bool
    error: Optional[str] = None
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    model: Optional[str] = None


@dataclass
class MockControl:
    latency_ms: int = 25
    fail_rate: float = 0.0
    fail_status: int = 503
    slow_ms: int = 0
    enabled: bool = True
    force_fail: bool = False


@dataclass
class RuntimeControls:
    disabled_providers: set[str] = field(default_factory=set)
    mock: MockControl = field(default_factory=MockControl)
    mock_backup: MockControl = field(default_factory=lambda: MockControl(latency_ms=15, fail_rate=0.0))


def estimate_tokens(payload: dict[str, Any]) -> int:
    text = []
    for message in payload.get("messages") or []:
        content = message.get("content", "")
        if isinstance(content, str):
            text.append(content)
        else:
            text.append(str(content))
    chars = sum(len(part) for part in text)
    prompt = max(1, chars // 4)
    max_tokens = int(payload.get("max_tokens") or 64)
    return prompt + max(1, max_tokens)


def _usage_from_body(body: dict[str, Any], payload: dict[str, Any]) -> tuple[int, int, int, Optional[str]]:
    usage = body.get("usage") or {}
    prompt = int(usage.get("prompt_tokens") or 0)
    completion = int(usage.get("completion_tokens") or 0)
    total = int(usage.get("total_tokens") or (prompt + completion))
    if total <= 0:
        total = estimate_tokens(payload)
        prompt = max(1, total // 2)
        completion = total - prompt
    return prompt, completion, total, body.get("model")


class OpenAICompatProvider:
    def __init__(self, name: str, base_url: str, api_key: str, model: str, extra_headers: Optional[dict] = None):
        self.name = name
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.model = model
        self.extra_headers = extra_headers or {}

    async def complete(self, client: httpx.AsyncClient, payload: dict[str, Any], timeout_s: float) -> ProviderResult:
        body = dict(payload)
        body["model"] = self.model
        body["stream"] = False
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            **self.extra_headers,
        }
        started = time.perf_counter()
        try:
            response = await client.post(
                f"{self.base_url}/chat/completions",
                json=body,
                headers=headers,
                timeout=timeout_s,
            )
            latency_ms = (time.perf_counter() - started) * 1000
            try:
                data = response.json()
            except ValueError:
                data = {"error": {"message": response.text[:500]}}
            if response.status_code >= 400:
                message = None
                if isinstance(data, dict):
                    err = data.get("error")
                    if isinstance(err, dict):
                        message = err.get("message")
                    elif isinstance(err, str):
                        message = err
                return ProviderResult(
                    ok=False,
                    status_code=response.status_code,
                    body=data if isinstance(data, dict) else {"error": {"message": str(data)}},
                    latency_ms=latency_ms,
                    retryable=response.status_code in RETRYABLE_STATUSES,
                    error=message or f"HTTP {response.status_code}",
                    model=self.model,
                )
            prompt, completion, total, model = _usage_from_body(data, payload)
            return ProviderResult(
                ok=True,
                status_code=response.status_code,
                body=data,
                latency_ms=latency_ms,
                retryable=False,
                prompt_tokens=prompt,
                completion_tokens=completion,
                total_tokens=total,
                model=model or self.model,
            )
        except httpx.TimeoutException:
            latency_ms = (time.perf_counter() - started) * 1000
            return ProviderResult(
                ok=False,
                status_code=504,
                body={"error": {"message": f"{self.name} timed out"}},
                latency_ms=latency_ms,
                retryable=True,
                error="timeout",
                model=self.model,
            )
        except httpx.HTTPError as exc:
            latency_ms = (time.perf_counter() - started) * 1000
            return ProviderResult(
                ok=False,
                status_code=502,
                body={"error": {"message": str(exc)}},
                latency_ms=latency_ms,
                retryable=True,
                error=str(exc),
                model=self.model,
            )


class MockProvider:
    def __init__(self, name: str, control: MockControl):
        self.name = name
        self.control = control
        self.model = f"{name}-model"

    async def complete(self, client: httpx.AsyncClient, payload: dict[str, Any], timeout_s: float) -> ProviderResult:
        del client  # mock does not use HTTP
        started = time.perf_counter()
        delay_ms = self.control.latency_ms + self.control.slow_ms
        if delay_ms:
            await asyncio.sleep(delay_ms / 1000.0)
        if (time.perf_counter() - started) > timeout_s:
            latency_ms = (time.perf_counter() - started) * 1000
            return ProviderResult(
                ok=False,
                status_code=504,
                body={"error": {"message": f"{self.name} timed out"}},
                latency_ms=latency_ms,
                retryable=True,
                error="timeout",
                model=self.model,
            )
        should_fail = self.control.force_fail or (
            self.control.fail_rate > 0 and random.random() < self.control.fail_rate
        )
        latency_ms = (time.perf_counter() - started) * 1000
        if should_fail or not self.control.enabled:
            status = self.control.fail_status if self.control.enabled else 503
            return ProviderResult(
                ok=False,
                status_code=status,
                body={"error": {"message": f"{self.name} failed", "type": "mock_error"}},
                latency_ms=latency_ms,
                retryable=status in RETRYABLE_STATUSES,
                error=f"{self.name} failed",
                model=self.model,
            )
        prompt_text = " ".join(
            m.get("content", "") if isinstance(m.get("content"), str) else str(m.get("content"))
            for m in payload.get("messages") or []
        )
        reply = f"Mock reply from {self.name}: {prompt_text[:180]}"
        prompt_tokens = max(1, len(prompt_text) // 4)
        completion_tokens = max(1, len(reply) // 4)
        body = {
            "id": f"chatcmpl-mock-{uuid.uuid4().hex[:12]}",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": payload.get("model") or self.model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": reply},
                    "finish_reason": "stop",
                }
            ],
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
            },
        }
        return ProviderResult(
            ok=True,
            status_code=200,
            body=body,
            latency_ms=(time.perf_counter() - started) * 1000,
            retryable=False,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            total_tokens=prompt_tokens + completion_tokens,
            model=body["model"],
        )


def build_providers(settings: Settings, runtime: RuntimeControls) -> dict[str, Any]:
    providers: dict[str, Any] = {}
    if settings.openrouter_api_key:
        providers["openrouter"] = OpenAICompatProvider(
            "openrouter",
            settings.openrouter_base_url,
            settings.openrouter_api_key,
            settings.openrouter_model,
            extra_headers={
                "HTTP-Referer": settings.http_referer,
                "X-Title": settings.app_title,
            },
        )
    if settings.groq_api_key:
        providers["groq"] = OpenAICompatProvider(
            "groq",
            settings.groq_base_url,
            settings.groq_api_key,
            settings.groq_model,
        )
    if settings.gemini_api_key:
        providers["gemini"] = OpenAICompatProvider(
            "gemini",
            settings.gemini_base_url,
            settings.gemini_api_key,
            settings.gemini_model,
        )
    if settings.enable_mock or "mock" in settings.resolved_provider_order():
        runtime.mock.latency_ms = settings.mock_latency_ms
        runtime.mock.fail_rate = settings.mock_fail_rate
        runtime.mock.fail_status = settings.mock_fail_status
        runtime.mock.slow_ms = settings.mock_slow_ms
        providers["mock"] = MockProvider("mock", runtime.mock)
        providers["mock_backup"] = MockProvider("mock_backup", runtime.mock_backup)
    return providers
