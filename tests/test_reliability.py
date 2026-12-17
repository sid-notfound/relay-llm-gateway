import asyncio

from tests.conftest import chat_payload


async def test_failover_when_primary_disabled(client, team, admin_headers):
    disable = await client.post("/internal/providers", headers=admin_headers, json={"disabled": ["mock"]})
    assert disable.status_code == 200
    try:
        response = await client.post("/v1/chat/completions", headers=team["headers"], json=chat_payload())
        assert response.status_code == 200
        assert response.headers["X-Relay-Provider"] == "mock_backup"
        assert response.headers["X-Relay-Failover"] == "1"
        request_id = response.headers["X-Request-Id"]
        log = await client.get(f"/v1/requests/{request_id}", headers=team["headers"])
        assert log.json()["failover"] is True
        assert log.json()["provider"] == "mock_backup"
    finally:
        await client.post("/internal/providers", headers=admin_headers, json={"disabled": []})


async def test_failover_when_primary_fails(client, team, admin_headers):
    await client.post(
        "/internal/mock",
        headers=admin_headers,
        json={"target": "mock", "force_fail": True, "fail_status": 503},
    )
    try:
        response = await client.post("/v1/chat/completions", headers=team["headers"], json=chat_payload())
        assert response.status_code == 200
        assert response.headers["X-Relay-Provider"] == "mock_backup"
    finally:
        await client.post(
            "/internal/mock",
            headers=admin_headers,
            json={"target": "mock", "force_fail": False, "fail_status": 503},
        )


async def test_does_not_retry_bad_requests(client, team, admin_headers):
    await client.post(
        "/internal/mock",
        headers=admin_headers,
        json={"target": "mock", "force_fail": True, "fail_status": 400},
    )
    # Keep backup healthy so a 400 from the first provider can still be observed in the log.
    try:
        response = await client.post("/v1/chat/completions", headers=team["headers"], json=chat_payload())
        request_id = response.headers["X-Request-Id"]
        log = await client.get(f"/v1/requests/{request_id}", headers=team["headers"])
        attempts = log.json()["attempts"]
        mock_attempts = [a for a in attempts if a.get("provider") == "mock" and "attempt" in a]
        assert len(mock_attempts) == 1
        assert mock_attempts[0]["status_code"] == 400
        assert mock_attempts[0]["retryable"] is False
    finally:
        await client.post(
            "/internal/mock",
            headers=admin_headers,
            json={"target": "mock", "force_fail": False, "fail_status": 503},
        )


async def test_circuit_opens_and_skips_primary(client, team, admin_headers):
    await client.post(
        "/internal/mock",
        headers=admin_headers,
        json={"target": "mock", "force_fail": True, "fail_status": 503},
    )
    try:
        first = await client.post("/v1/chat/completions", headers=team["headers"], json=chat_payload("one"))
        second = await client.post("/v1/chat/completions", headers=team["headers"], json=chat_payload("two"))
        assert first.status_code == 200
        assert second.status_code == 200
        metrics = await client.get("/metrics")
        assert metrics.json()["circuits"]["mock"]["state"] == "open"
        third = await client.post("/v1/chat/completions", headers=team["headers"], json=chat_payload("three"))
        assert third.status_code == 200
        log = await client.get(f"/v1/requests/{third.headers['X-Request-Id']}", headers=team["headers"])
        skipped = [a for a in log.json()["attempts"] if a.get("skipped") == "circuit_open"]
        assert skipped
        await asyncio.sleep(0.5)
        await client.post(
            "/internal/mock",
            headers=admin_headers,
            json={"target": "mock", "force_fail": False, "fail_status": 503},
        )
        probe = await client.post("/v1/chat/completions", headers=team["headers"], json=chat_payload("probe"))
        assert probe.status_code == 200
        assert probe.headers["X-Relay-Provider"] == "mock"
    finally:
        await client.post(
            "/internal/mock",
            headers=admin_headers,
            json={"target": "mock", "force_fail": False, "fail_status": 503},
        )
        await client.post("/internal/providers", headers=admin_headers, json={"disabled": []})
