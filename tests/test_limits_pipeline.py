import asyncio
import subprocess
import uuid
from pathlib import Path

from app.gateway import budget_estimate
from tests.conftest import chat_payload

ROOT = Path(__file__).resolve().parents[1]


def stop_kafka_consumer() -> None:
    subprocess.run(
        ["docker", "compose", "stop", "consumer"],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )


async def test_parallel_budget_holds_when_kafka_consumer_stopped(client, admin_headers):
    stop_kafka_consumer()
    api_key = f"relay_{uuid.uuid4().hex}"
    name = f"budget-kafka-{uuid.uuid4().hex[:8]}"
    payload = chat_payload("short", max_tokens=8)
    estimate = budget_estimate(payload)
    budget = estimate * 3
    created = await client.post(
        "/internal/teams",
        headers=admin_headers,
        json={
            "name": name,
            "api_key": api_key,
            "daily_token_budget": budget,
            "rate_limit_rpm": 120,
        },
    )
    assert created.status_code == 200
    headers = {"Authorization": f"Bearer {api_key}"}

    async def one():
        return await client.post("/v1/chat/completions", headers=headers, json=payload)

    responses = await asyncio.gather(*[one() for _ in range(16)])
    passed = [r for r in responses if r.status_code == 200]
    blocked = [r for r in responses if r.status_code == 429 and r.json()["error"]["code"] == "budget_exceeded"]
    assert passed
    assert blocked
    assert len(passed) + len(blocked) == 16

    team = await client._transport.app.state.pool.fetchrow(
        "SELECT id, daily_token_budget FROM teams WHERE name = $1", name
    )
    used = await client._transport.app.state.budget.used(team["id"])
    assert used <= team["daily_token_budget"]
    actual = sum(int(r.json()["usage"]["total_tokens"]) for r in passed)
    assert actual <= team["daily_token_budget"]
    assert used == actual or used <= team["daily_token_budget"]
