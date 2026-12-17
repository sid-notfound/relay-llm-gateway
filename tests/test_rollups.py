from datetime import datetime, timedelta, timezone
from uuid import uuid4

from app.db import insert_log_once
from app.rollups import rollup_hour


async def test_hourly_rollups_are_idempotent(client):
    pool = client._transport.app.state.pool
    hour = datetime(2024, 3, 1, 4, 0, tzinfo=timezone.utc)
    end = hour + timedelta(hours=1)
    await pool.execute("DELETE FROM request_logs WHERE created_at >= $1 AND created_at < $2", hour, end)
    await pool.execute("DELETE FROM hourly_team_usage WHERE hour_start = $1", hour)
    await pool.execute("DELETE FROM hourly_provider_health WHERE hour_start = $1", hour)
    team_a = uuid4()
    team_b = uuid4()
    rows = [
        (team_a, "mock", 20.0, 10, "success", False),
        (team_a, "mock", 40.0, 12, "success", False),
        (team_b, "mock_backup", 30.0, 8, "provider_error", True),
    ]
    for index, (team_id, provider, latency, tokens, outcome, failover) in enumerate(rows):
        await insert_log_once(
            pool,
            {
                "request_id": uuid4(),
                "team_id": team_id,
                "provider": provider,
                "model": "test",
                "latency_ms": latency,
                "prompt_tokens": tokens,
                "completion_tokens": 0,
                "total_tokens": tokens,
                "outcome": outcome,
                "status_code": 200 if outcome == "success" else 503,
                "error": None,
                "failover": failover,
                "attempts": [],
                "created_at": hour + timedelta(minutes=index),
            },
            ignore_duplicate=True,
        )

    first = await rollup_hour(pool, hour)
    second = await rollup_hour(pool, hour)
    assert first["ok"] is True
    assert second["ok"] is True
    assert first["usage_requests"] == second["usage_requests"] == 3
    assert first["usage_tokens"] == second["usage_tokens"] == 30
    assert first["provider_requests"] == second["provider_requests"] == 3

    usage = await pool.fetch(
        "SELECT team_id, requests, tokens FROM hourly_team_usage WHERE hour_start = $1 ORDER BY tokens",
        hour,
    )
    assert len(usage) == 2
    health = await pool.fetch(
        "SELECT provider, requests FROM hourly_provider_health WHERE hour_start = $1 ORDER BY provider",
        hour,
    )
    assert [row["provider"] for row in health] == ["mock", "mock_backup"]
    assert sum(row["requests"] for row in health) == 3
