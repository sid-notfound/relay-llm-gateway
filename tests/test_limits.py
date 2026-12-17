import asyncio
import uuid

from tests.conftest import chat_payload


async def test_parallel_requests_cannot_exceed_rate_limit(client, admin_headers):
    api_key = f"relay_{uuid.uuid4().hex}"
    name = f"limit-{uuid.uuid4().hex[:8]}"
    created = await client.post(
        "/internal/teams",
        headers=admin_headers,
        json={"name": name, "api_key": api_key, "daily_token_budget": 100000, "rate_limit_rpm": 5},
    )
    assert created.status_code == 200
    headers = {"Authorization": f"Bearer {api_key}"}

    async def one():
        return await client.post("/v1/chat/completions", headers=headers, json=chat_payload("burst"))

    responses = await asyncio.gather(*[one() for _ in range(20)])
    passed = [r for r in responses if r.status_code == 200]
    limited = [r for r in responses if r.status_code == 429]
    assert len(passed) <= 5
    assert len(passed) >= 1
    assert len(limited) >= 15
    assert len(passed) + len(limited) == 20


async def test_daily_budget_blocks_when_exhausted(client, admin_headers):
    api_key = f"relay_{uuid.uuid4().hex}"
    name = f"budget-{uuid.uuid4().hex[:8]}"
    created = await client.post(
        "/internal/teams",
        headers=admin_headers,
        json={"name": name, "api_key": api_key, "daily_token_budget": 1, "rate_limit_rpm": 100},
    )
    assert created.status_code == 200
    headers = {"Authorization": f"Bearer {api_key}"}
    first = await client.post(
        "/v1/chat/completions",
        headers=headers,
        json=chat_payload("hi", max_tokens=1),
    )
    # Estimate is prompt tokens + max_tokens, so a 1-token budget is too small for this request.
    assert first.status_code == 429
    assert first.json()["error"]["code"] == "budget_exceeded"


async def test_budget_allows_small_request_then_blocks(client, admin_headers):
    api_key = f"relay_{uuid.uuid4().hex}"
    name = f"budget2-{uuid.uuid4().hex[:8]}"
    created = await client.post(
        "/internal/teams",
        headers=admin_headers,
        json={"name": name, "api_key": api_key, "daily_token_budget": 80, "rate_limit_rpm": 100},
    )
    assert created.status_code == 200
    headers = {"Authorization": f"Bearer {api_key}"}
    first = await client.post(
        "/v1/chat/completions",
        headers=headers,
        json=chat_payload("short", max_tokens=8),
    )
    assert first.status_code == 200
    blocked = None
    for _ in range(20):
        response = await client.post(
            "/v1/chat/completions",
            headers=headers,
            json=chat_payload("short", max_tokens=8),
        )
        if response.status_code == 429:
            blocked = response
            break
    assert blocked is not None
    assert blocked.json()["error"]["code"] == "budget_exceeded"
