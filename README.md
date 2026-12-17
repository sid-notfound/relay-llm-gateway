# Relay

Every product team shipping an AI feature eventually hits the same wall. The app talks to one model provider. That provider rate-limits, times out, or changes the free quota. A second team copies the same key. Nobody can say who spent the tokens, which provider answered, or why yesterday’s demo failed.

Relay is the layer that sits in front of those providers. An app sends one OpenAI-style chat request. Relay checks the team key, applies a Redis rate limit and a daily token budget, calls the first provider, retries only the failures worth retrying, and moves to a backup when the first path is still down. The call is stored in PostgreSQL under a request ID. The dashboard reads those logs.

That is the control plane a company needs once model features leave a single notebook and start serving more than one team.

## Why this exists now

The current wave of AI products is not blocked on another chat UI. It is blocked on operations:

- Free and paid providers both return 429s under bursty product traffic.
- A single outage takes the whole feature down if the app is wired to one vendor.
- Finance and platform teams need a hard stop on tokens, not a hope that clients behave.
- Support needs a request ID when a user says “the model failed.”

Relay treats those as backend problems. The client keeps a familiar `/v1/chat/completions` contract. The gateway owns keys, limits, failover, and the audit trail.

## Use cases

| Who | What they get |
| --- | --- |
| Product engineers adding chat, search, or a copilot | One HTTP API. Provider keys stay on the server. |
| Platform teams serving several internal apps | Per-team keys, a token-bucket rate limit, and a daily token budget. |
| On-call during a provider incident | Automatic failover, retries on 429/5xx, and a circuit breaker that stops hammering a dead provider. |
| Anyone debugging a bad answer or a timeout | `X-Request-Id`, provider name, latency, token counts, and the attempt list in PostgreSQL. |
| A reviewer or interviewer | A running FastAPI service, Redis Lua, SQL budgets, Docker Compose, pytest, CI, and measured results. |

Local Compose starts on the mock providers, so the full path can be exercised without spending a free-tier quota. With OpenRouter and Groq keys set, Relay uses OpenRouter free models first and Groq as the backup.

## Architecture

```mermaid
flowchart LR
  App[Client app] --> API[FastAPI Relay]
  API --> Auth[Hashed team key]
  Auth --> RL[Redis token bucket]
  RL --> Budget[PostgreSQL daily budget]
  Budget --> P1[OpenRouter]
  P1 -->|timeout / 429 / 5xx| P2[Groq]
  P2 -->|still failing| Mock[Mock provider]
  API --> Logs[PostgreSQL request logs]
  Logs --> Dash[Dashboard]
```

A request walks this path:

1. Hash the bearer token and look up the team.
2. Take one token from that team’s Redis bucket. The check and the decrement run in one Lua script.
3. Reserve estimated tokens against the daily budget in a locked PostgreSQL row.
4. Call the first healthy provider with a timeout. Retry 429 and 5xx with backoff. Leave HTTP 400 alone.
5. If that provider is exhausted, try the next one. Skip a provider whose circuit is open.
6. Settle the token reservation, write the log, and return OpenAI-format JSON with `X-Request-Id`.

If Redis is down, Relay returns 503. The limiter stays in the path.

## Quickstart

```bash
cp .env.example .env
docker compose up --build
```

The API listens on `http://localhost:8000`.

| Endpoint | Role |
| --- | --- |
| `POST /v1/chat/completions` | OpenAI-format chat |
| `GET /health` | Postgres and Redis |
| `GET /metrics` | Counters, circuits, mock settings |
| `GET /dashboard` | Charts from the request log |

## Example request

```bash
curl -sS http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer relay_demo_local_only" \
  -H "Content-Type: application/json" \
  -d '{"model":"relay-demo","messages":[{"role":"user","content":"Say hello in one short sentence."}],"max_tokens":32}'
```

The body is a normal chat completion. Headers carry the trace:

- `X-Request-Id` — stored with the log row
- `X-Relay-Provider` — who answered
- `X-Relay-Failover` — `1` when a later provider served the call

To use real providers, put `OPENROUTER_API_KEY` and `GROQ_API_KEY` in `.env` and clear `PROVIDER_ORDER`, or set `PROVIDER_ORDER=openrouter,groq`.

Provider defaults checked against official docs in December 2026:

- OpenRouter chat completions: `https://openrouter.ai/api/v1/chat/completions`, model `openrouter/free`. Free models allow 20 requests per minute and 50 requests per day until the account has purchased credits. [FAQ](https://openrouter.ai/docs/faq), [limits](https://openrouter.ai/docs/api_reference/limits).
- Groq chat completions: `https://api.groq.com/openai/v1/chat/completions`, model `openai/gpt-oss-20b`. Groq’s deprecation log shut down `llama-3.1-8b-instant` and `llama-3.3-70b-versatile` for free and developer tiers on 16 August 2026 and recommends `openai/gpt-oss-20b`. [Deprecations](https://console.groq.com/docs/deprecations), [rate limits](https://console.groq.com/docs/rate-limits).

## Design decisions

These are the choices that make the gateway usable under load, not just correct on a single curl.

**Hashed team keys.** Relay stores SHA-256 of the key. A database leak does not hand over usable credentials.

**Token bucket, written as Lua.** A product burst should be allowed up to the bucket size, then paced by the refill rate. Doing that in application memory fails as soon as two workers share a team. Redis runs the refill and the take as one script, so a parallel burst cannot all spend the last token.

**Budgets in PostgreSQL.** Rate limits cap request pace. Budgets cap daily tokens. Relay locks the team row, reserves an estimate, then settles to the usage the provider returned.

**Retries with a short list.** Timeouts, 429, and 5xx can recover. A 400 will fail again. Retrying a 400 wastes the timeout budget and hides a client bug.

**Circuit breaker.** After repeated failures the breaker opens and Relay skips that provider. After a cooldown it sends one probe. A success closes the circuit. A failure opens it again. That is how a retry loop stops making an outage worse.

**Fail closed on Redis.** Skipping the limiter during a Redis outage would let a noisy team drain the provider quota. Relay returns 503 until Redis answers.

**Mock providers in the same path.** Load tests and failover drills run against a mock that can be slowed or failed on purpose. The same gateway code serves OpenRouter and Groq when keys are present.

Streaming, self-serve signup, Prometheus, and Grafana stay out of this build so the request path stays readable.

## Results

Every number in this table is taken from a file in `results/`. Load tests used the mock provider on an Apple M5, 10 CPUs, macOS arm64, Python 3.12.13 (`results/summary.json`).

| Measure | Provider | Result | Source |
| --- | --- | --- | --- |
| Delay added by the gateway | mock | p50 **+8.16 ms**, p95 **+8.90 ms**. Direct mock p50 29.96 ms / p95 31.73 ms. Through Relay p50 38.12 ms / p95 40.63 ms. | `results/summary.json` |
| Requests handled per second | mock | Peak **700.8** successful requests/s at 64 workers. At 128 workers: 678.5 rps, p95 116.7 ms. No errors in the ramp. | `results/summary.json` |
| Success rate with and without fallback | mock | Injected fail rate 0.4, retries off, circuit held open: **60.5%** without fallback, **100%** with fallback. | `results/fallback_no_retries.json` |
| Success rate with retries on | mock | Same 0.4 fail rate, `MAX_RETRIES=2`: **91.5%** without fallback, **100%** with fallback. | `results/benchmark.json` |
| Rate limit accuracy | mock | Burst of 30 against rpm 8: **8 passed**, **22 limited**. | `results/benchmark.json` |
| Time to recover | mock | Primary disabled: backup answered **8/8**. After re-enable, primary served again in **0.032 s**. | `results/benchmark.json` |
| Trace replay | mock | 40 Azure conversation-trace rows, **40 successes**, p50 35.8 ms, p95 39.1 ms. | `results/trace_replay_summary.json` |
| Real latency and error rate per provider | real | Dolly sample against OpenRouter and Groq is recorded in `results/real_provider_samples.json`. | `results/real_provider_samples.json` |

What the numbers say:

- The gateway adds under 9 ms at p95 on this machine, on top of a mock that already sleeps about 25 ms.
- Failover is the difference between a 60.5% success rate and a 100% success rate when 40% of primary calls fail and retries are off.
- With retries left on, many of those failures never reach the backup. The 91.5% → 100% gap is smaller, and that is the honest production-shaped result.
- The rate limiter matched the configured ceiling on a 30-way burst.
- Throughput flattened near 700 rps here. The mock’s 25 ms sleep dominates that ceiling. This is a laptop measurement, not a provider-network SLA.

Next measurements worth taking: the same benchmark on the hosted process, Dolly samples against OpenRouter and Groq over several days, and circuit state in Redis so more than one API process shares the breaker.

## Limitations

- One region, no streaming.
- Circuit breaker state lives in process memory.
- The pre-call token estimate can reserve more or less than the final usage.
- Mock answers measure the gateway, not model quality.
- Free provider quotas are too small for load tests, which is why the ramp stays on the mock.

## Data credits

- Azure LLM inference trace 2023, CC-BY. Patel et al., “Splitwise: Efficient generative LLM inference using phase splitting,” ISCA 2024. Token counts drive mock replay. The trace has no prompt text.
- [databricks-dolly-15k](https://huggingface.co/datasets/databricks/databricks-dolly-15k), CC BY-SA 3.0. Human-written prompts for real-provider samples.

`python scripts/download_data.py` fetches both. The files stay in `data/` and stay out of Git.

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

CI runs the same pytest suite and a secret scan on every push.

## Stack

Python, FastAPI, Redis, PostgreSQL, pytest, Docker Compose, GitHub Actions. Dashboard is one HTML page with charts over the request log.
