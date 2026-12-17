import os
import uuid

import pytest
from httpx import ASGITransport, AsyncClient

os.environ.setdefault("DATABASE_URL", "postgresql://relay:relay@localhost:5432/relay")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("ENABLE_MOCK", "true")
os.environ.setdefault("PROVIDER_ORDER", "mock,mock_backup")
os.environ.setdefault("OPENROUTER_API_KEY", "")
os.environ.setdefault("GROQ_API_KEY", "")
os.environ.setdefault("GEMINI_API_KEY", "")
os.environ.setdefault("MAX_RETRIES", "0")
os.environ.setdefault("RETRY_BACKOFF_S", "0.01")
os.environ.setdefault("CIRCUIT_FAILURE_THRESHOLD", "2")
os.environ.setdefault("CIRCUIT_COOLDOWN_S", "0.4")
os.environ.setdefault("MOCK_LATENCY_MS", "5")
os.environ.setdefault("MOCK_FAIL_RATE", "0")
os.environ.setdefault("RELAY_DEMO_API_KEY", "relay_demo_local_only")
os.environ.setdefault("RELAY_ADMIN_TOKEN", "relay_admin_local_only")
os.environ.setdefault("DEFAULT_RATE_LIMIT_RPM", "60")
os.environ.setdefault("DEFAULT_DAILY_TOKEN_BUDGET", "20000")
os.environ.setdefault("PROVIDER_TIMEOUT_S", "2")
os.environ.setdefault("EVENT_SINK", "db")
os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

from app.config import get_settings
from app.main import app

get_settings.cache_clear()


@pytest.fixture
async def client():
    transport = ASGITransport(app=app)
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac


@pytest.fixture
def admin_headers():
    return {"X-Admin-Token": os.environ["RELAY_ADMIN_TOKEN"]}


@pytest.fixture
async def team(client, admin_headers):
    name = f"team-{uuid.uuid4().hex[:10]}"
    api_key = f"relay_{uuid.uuid4().hex}"
    response = await client.post(
        "/internal/teams",
        headers=admin_headers,
        json={
            "name": name,
            "api_key": api_key,
            "daily_token_budget": 5000,
            "rate_limit_rpm": 30,
        },
    )
    assert response.status_code == 200
    return {"name": name, "api_key": api_key, "headers": {"Authorization": f"Bearer {api_key}"}}


def chat_payload(text="Hello from the test suite", max_tokens=16):
    return {
        "model": "relay-test",
        "messages": [{"role": "user", "content": text}],
        "max_tokens": max_tokens,
    }
