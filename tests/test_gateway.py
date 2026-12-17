import uuid

from app.db import hash_api_key
from tests.conftest import chat_payload


async def test_health_ok(client):
    response = await client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["postgres"] is True
    assert body["redis"] is True


async def test_rejects_missing_key(client):
    response = await client.post("/v1/chat/completions", json=chat_payload())
    assert response.status_code == 401
    assert "X-Request-Id" in response.headers


async def test_rejects_bad_key(client):
    response = await client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer not-a-real-key"},
        json=chat_payload(),
    )
    assert response.status_code == 401


async def test_chat_success_is_logged(client, team):
    response = await client.post("/v1/chat/completions", headers=team["headers"], json=chat_payload())
    assert response.status_code == 200
    body = response.json()
    assert body["choices"][0]["message"]["content"]
    request_id = response.headers["X-Request-Id"]
    log = await client.get(f"/v1/requests/{request_id}", headers=team["headers"])
    assert log.status_code == 200
    row = log.json()
    assert row["outcome"] == "success"
    assert row["provider"] == "mock"
    assert row["total_tokens"] > 0
    assert uuid.UUID(row["request_id"])


async def test_keys_are_stored_hashed(client, team):
    row = await client._transport.app.state.pool.fetchrow(
        "SELECT api_key_hash FROM teams WHERE name = $1", team["name"]
    )
    assert row["api_key_hash"] == hash_api_key(team["api_key"])
    assert team["api_key"] not in row["api_key_hash"]


async def test_stream_rejected(client, team):
    payload = chat_payload()
    payload["stream"] = True
    response = await client.post("/v1/chat/completions", headers=team["headers"], json=payload)
    assert response.status_code == 400


async def test_metrics_and_dashboard(client, team):
    await client.post("/v1/chat/completions", headers=team["headers"], json=chat_payload())
    metrics = await client.get("/metrics")
    assert metrics.status_code == 200
    assert "logs" in metrics.json()
    dashboard = await client.get("/dashboard")
    assert dashboard.status_code == 200
    assert "Relay" in dashboard.text
    data = await client.get("/dashboard/data")
    assert data.status_code == 200
    assert "totals" in data.json()
