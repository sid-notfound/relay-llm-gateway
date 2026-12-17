from functools import lru_cache
from typing import List

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql://relay:relay@localhost:5432/relay"
    redis_url: str = "redis://localhost:6379/0"

    openrouter_api_key: str = ""
    groq_api_key: str = ""
    gemini_api_key: str = ""
    openrouter_base_url: str = "https://openrouter.ai/api/v1"
    groq_base_url: str = "https://api.groq.com/openai/v1"
    gemini_base_url: str = "https://generativelanguage.googleapis.com/v1beta/openai"
    openrouter_model: str = "openrouter/free"
    groq_model: str = "openai/gpt-oss-20b"
    gemini_model: str = "gemini-4-hydrogen"

    provider_timeout_s: float = 20.0
    max_retries: int = 2
    retry_backoff_s: float = 0.25
    circuit_failure_threshold: int = 5
    circuit_cooldown_s: float = 30.0
    default_rate_limit_rpm: int = 60
    default_daily_token_budget: int = 20000

    enable_mock: bool = True
    mock_latency_ms: int = 25
    mock_fail_rate: float = 0.0
    mock_fail_status: int = 503
    mock_slow_ms: int = 0

    relay_demo_api_key: str = "relay_demo_local_only"
    relay_demo_team: str = "demo"
    relay_admin_token: str = "relay_admin_local_only"
    provider_order: str = ""

    app_name: str = "Relay"
    http_referer: str = "https://github.com/sid-notfound/relay-llm-gateway"
    app_title: str = "Relay LLM Gateway"

    # db keeps the free deployment working without Kafka. kafka is the event pipeline.
    event_sink: str = "db"
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_request_topic: str = "relay.requests"
    kafka_dlq_topic: str = "relay.requests.dlq"
    kafka_consumer_group: str = "relay-log-writer"
    kafka_request_timeout_ms: int = 1500

    def resolved_provider_order(self) -> List[str]:
        if self.provider_order.strip():
            return [p.strip() for p in self.provider_order.split(",") if p.strip()]
        order: List[str] = []
        if self.openrouter_api_key:
            order.append("openrouter")
        if self.groq_api_key:
            order.append("groq")
        if self.gemini_api_key:
            order.append("gemini")
        if self.enable_mock:
            order.append("mock")
        if not order:
            order.append("mock")
        return order


@lru_cache
def get_settings() -> Settings:
    return Settings()
