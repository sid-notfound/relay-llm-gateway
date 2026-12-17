# Relay

Relay is one API that apps call instead of calling an AI provider directly. It checks a team key, applies Redis rate limits and daily token budgets, fails over to a backup provider, and logs every request.

**Live link:** not deployed yet. Render, Neon, and Upstash accounts are still needed. Render’s free web service sleeps after 15 idle minutes and takes about a minute to wake. Put a demo key with a small budget in Render settings for visitors.

## Architecture

```mermaid
flowchart LR
  App[Client app] --> API[FastAPI Relay]
  API --> Auth[Hashed team key]
  Auth --> RL[Redis token bucket]
  RL --> Budget[PostgreSQL daily budget]
  Budget --> P1[OpenRouter free models]
  P1 -->|timeout / 429 / 5xx| P2[Groq free tier]
  P2 -->|still failing| Mock[Mock provider]
  API --> Logs[PostgreSQL request logs]
  Logs --> Dash[Dashboard]
```

Local default order is `mock` then `mock_backup` so the gateway runs without paid keys. When `OPENROUTER_API_KEY` and `GROQ_API_KEY` are set and `PROVIDER_ORDER` is empty, Relay uses OpenRouter first and Groq as backup.

## Quickstart

```bash
cp .env.example .env
docker compose up --build
```

The API listens on `http://localhost:8000`.

- Health: `GET /health`
- Metrics: `GET /metrics`
- Dashboard: `GET /dashboard`

## Example request

```bash
curl -sS http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer relay_demo_local_only" \
  -H "Content-Type: application/json" \
  -d '{"model":"relay-demo","messages":[{"role":"user","content":"Say hello in one short sentence."}],"max_tokens":32}'
```

The response is OpenAI chat-completions JSON. `X-Request-Id` traces the call. The same id is stored in PostgreSQL.

If you add real keys, clear `PROVIDER_ORDER` or set `PROVIDER_ORDER=openrouter,groq`. Current defaults, checked against provider docs in December 2026:

- OpenRouter: `POST https://openrouter.ai/api/v1/chat/completions`, model `openrouter/free`. Free models are limited to 20 requests per minute and 50 requests per day until the account has purchased credits. Sources: [OpenRouter FAQ](https://openrouter.ai/docs/faq), [OpenRouter limits](https://openrouter.ai/docs/api_reference/limits).
- Groq: `POST https://api.groq.com/openai/v1/chat/completions`, model `openai/gpt-oss-20b`. Groq’s deprecation log shut down `llama-3.1-8b-instant` and `llama-3.3-70b-versatile` for free and developer tiers on 16 August 2026 and recommends `openai/gpt-oss-20b`. Source: [Groq deprecations](https://console.groq.com/docs/deprecations). Free-plan limits are on [Groq rate limits](https://console.groq.com/docs/rate-limits); the account Limits page is the exact ceiling.

## Design decisions

- Team keys are stored as SHA-256 hashes. The plaintext key is shown only when a team is created.
- Rate limits use a Redis token bucket in one Lua script, so a parallel burst cannot all pass the last token.
- Daily budgets live in PostgreSQL. Relay reserves an estimated token count in a row lock, then settles the reservation to the actual usage.
- The gateway retries 429 and 5xx with backoff. It does not retry HTTP 400.
- A circuit breaker opens after repeated provider failures, skips that provider, then sends one probe after a cooldown.
- If Redis is down, Relay returns 503. It does not skip the limiter.
- Streaming, sign-up, Prometheus, and Grafana are left out on purpose.

## Results

All figures below come from files in `results/`. Load tests used the mock provider. Real OpenRouter and Groq samples were not collected because provider keys were not present.

Machine for the mock run: Apple M5, 10 CPUs, macOS arm64, Python 3.12.13. Source: `results/summary.json`.

| Measure | Label | Result | Source |
| --- | --- | --- | --- |
| Delay added by the gateway | mock | p50 +8.16 ms, p95 +8.90 ms. Direct mock p50 29.96 ms / p95 31.73 ms. Through Relay p50 38.12 ms / p95 40.63 ms. | `results/summary.json` |
| Requests handled per second | mock | Peak 700.8 successful requests/s at 64 workers. At 128 workers, 678.5 rps and p95 116.7 ms. No errors in the ramp. | `results/summary.json` |
| Success rate with and without fallback | mock | Injected mock fail rate 0.4, retries off, circuit held open: 60.5% without fallback, 100% with fallback. | `results/fallback_no_retries.json` |
| Success rate with retries on | mock | Same 0.4 fail rate, `MAX_RETRIES=2`: 91.5% without fallback, 100% with fallback. Retries hid many injected failures. | `results/benchmark.json` |
| Rate limit accuracy | mock | Burst of 30 against rpm 8: 8 passed, 22 limited. | `results/benchmark.json` |
| Time to recover | mock | Primary disabled: backup answered 8/8. After re-enable, primary served again in 0.032 s. | `results/benchmark.json` |
| Trace replay | mock | 40 conversation-trace rows, 40 successes, p50 35.8 ms, p95 39.1 ms. | `results/trace_replay_summary.json` |
| Real latency and error rate per provider | real | Not collected. | `results/real_provider_samples.json` |

Weak spots:

- The success-rate gap with retries on is small, because three attempts already recover most 40% mock failures. Fallback still matters when the primary is fully down.
- Throughput flattened near 700 rps on this laptop. The mock sleeps 25 ms, so this is not a provider-network number.
- Recovery time only measures re-enable after an admin disable, not a real provider outage.
- Real-provider latency is still missing. Collect it over several days with `scripts/collect_real_samples.py` because OpenRouter free models allow 50 requests a day without credits.

What I would fix next: run the same benchmark on the deployed host, collect Dolly samples against OpenRouter and Groq, and store circuit state in Redis so more than one API process shares it.

## Limitations

- Proof of concept, one region, no streaming.
- Circuit breaker state is in process memory.
- Token estimates before the provider call can reserve more or less than the final usage.
- Mock answers are local and do not measure model quality.
- Free provider quotas are too small for load tests.

## Data credits

- Azure LLM inference trace 2023, CC-BY. Patel et al., “Splitwise: Efficient generative LLM inference using phase splitting,” ISCA 2024. Used for token-count replay against the mock provider. The trace has no prompt text.
- [databricks-dolly-15k](https://huggingface.co/datasets/databricks/databricks-dolly-15k), CC BY-SA 3.0. Human-written prompts for real-provider samples.

Download both with `python scripts/download_data.py`. The files stay in `data/` and are not committed.

## Tests and benchmarks

```bash
docker compose up -d postgres redis
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pytest -q
python scripts/download_data.py
python scripts/replay_trace.py
python scripts/benchmark.py
```

## Deploy

`render.yaml` is ready for a Render web service. Set `DATABASE_URL` from Neon, `REDIS_URL` from Upstash, provider keys, and a small-budget demo key. The free Render instance sleeps after 15 idle minutes.
