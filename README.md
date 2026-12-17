# Relay

Every product team shipping an AI feature eventually hits the same wall. The app talks to one model provider. That provider rate-limits, times out, or changes the free quota. A second team copies the same key. Nobody can say who spent the tokens, which provider answered, or why yesterday’s demo failed.

Relay is the layer that sits in front of those providers. An app sends one OpenAI-style chat request. Relay checks the team key, applies a Redis rate limit and a daily token budget, calls the first provider, retries only the failures worth retrying, and moves to a backup when the first path is still down. Each call becomes one event. PostgreSQL stores the audit trail. An hourly Airflow job rolls those logs into usage and provider-health tables.

That is the control plane a company needs once model features leave a single notebook and start serving more than one team.

## Why this exists now

The current wave of AI products is blocked on operations:

- Free and paid providers both return 429s under bursty product traffic.
- A single outage takes the whole feature down if the app is wired to one vendor.
- Finance and platform teams need a hard stop on tokens, not a hope that clients behave.
- Support needs a request ID when a user says “the model failed.”
- Usage reporting has to stay correct when a log writer is down, a job is rerun, or yesterday is backfilled.

Relay treats those as backend problems. The client keeps a familiar `/v1/chat/completions` contract. The gateway owns keys, limits, failover, the audit trail, and the hourly totals.

## Use cases

| Who | What they get |
| --- | --- |
| Product engineers adding chat, search, or a copilot | One HTTP API. Provider keys stay on the server. |
| Platform teams serving several internal apps | Per-team keys, a Redis token-bucket rate limit, and an atomic daily token budget. |
| On-call during a provider incident | Automatic failover, retries on 429/5xx, and a circuit breaker that stops hammering a dead provider. |
| Anyone debugging a bad answer or a timeout | `X-Request-Id`, provider name, latency, token counts, and the attempt list in PostgreSQL. |
| Finance or ops reading yesterday’s spend | Hourly team usage and provider health tables that stay the same after a rerun or backfill. |
| A reviewer or interviewer | FastAPI, Redis Lua, Kafka, a Postgres consumer, Airflow, Docker Compose, pytest, CI, and measured results. |

Local Compose runs Kafka and the log consumer. `EVENT_SINK=db` keeps a free deployment working without Kafka. With a Gemini key set, Relay calls Gemini first and keeps the mock as backup. OpenRouter and Groq stay available when those keys are present.

## Architecture

```mermaid
flowchart LR
  App[Client app] --> API[FastAPI Relay]
  API --> Auth[Hashed team key]
  Auth --> RL[Redis token bucket]
  RL --> Budget[Redis daily budget]
  Budget --> P1[Gemini / OpenRouter]
  P1 -->|timeout / 429 / 5xx| P2[Groq / backup]
  P2 -->|still failing| Mock[Mock provider]
  API -->|EVENT_SINK=db| Logs[PostgreSQL request logs]
  API -->|EVENT_SINK=kafka| Kafka[Kafka relay.requests]
  Kafka --> Consumer[Log consumer]
  Consumer --> Logs
  Kafka -->|bad message| DLQ[relay.requests.dlq]
  Logs --> Dash[Dashboard]
  Logs --> Airflow[Airflow hourly rollups]
  Airflow --> Usage[hourly_team_usage]
  Airflow --> Health[hourly_provider_health]
```

A request walks this path:

1. Hash the bearer token and look up the team.
2. Take one token from that team’s Redis bucket. The check and the decrement run in one Lua script.
3. Reserve estimated tokens on a Redis counter keyed by team and UTC day. The reserve is one Lua script, and the key expires after the day.
4. Call the first healthy provider with a timeout. Retry 429 and 5xx with backoff. Leave HTTP 400 alone.
5. If that provider is exhausted, try the next one. Skip a provider whose circuit is open.
6. Correct the Redis budget with the tokens the provider returned, or refund the reservation on failure.
7. Emit one request event. In `db` mode the gateway writes PostgreSQL before the handler returns. In `kafka` mode it publishes to `relay.requests` keyed by `team_id` and does not wait for the consumer.
8. Return OpenAI-format JSON with `X-Request-Id`.

Live rate limits and budgets read Redis only. Kafka lag and Airflow tables are for reporting.

If Redis is down, Relay returns 503. If Kafka is down, the gateway still serves and increments `dropped_events` on `/metrics`.

## Quickstart

```bash
cp .env.example .env
docker compose up --build
```

That starts Postgres, Redis, Kafka in KRaft mode, the API, and the log consumer. Airflow is optional:

```bash
docker compose --profile airflow up --build
```

The API listens on `http://localhost:8000`. Airflow, when started, listens on `http://localhost:8080`.

Set `EVENT_SINK=db` in `.env` if you want the request path to write PostgreSQL directly. Compose overrides that to `kafka` so the consumer is in the default local stack. Render’s free blueprint sets `EVENT_SINK=db`.

| Endpoint | Role |
| --- | --- |
| `POST /v1/chat/completions` | OpenAI-format chat |
| `GET /health` | Postgres and Redis |
| `GET /metrics` | Counters, circuits, mock settings, dropped events |
| `GET /dashboard` | Charts from the request log |
| `GET /v1/requests/{id}` | One stored request |

In Kafka mode the request row appears after the consumer commits the write.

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

To use Gemini, put `GEMINI_API_KEY` in `.env` and set `PROVIDER_ORDER=gemini,mock`. OpenRouter and Groq keys still work the same way.

Provider defaults checked against official docs in December 2026:

- Gemini OpenAI-compatible chat: `https://generativelanguage.googleapis.com/v1beta/openai/chat/completions`. The docs example model is `gemini-4-hydrogen`. The live sample on this key used `gemini-3.5-flash-lite` after `gemini-4-hydrogen` returned 503. [OpenAI compatibility](https://ai.google.dev/gemini-api/docs/openai), [models](https://ai.google.dev/gemini-api/docs/models).
- OpenRouter chat completions: `https://openrouter.ai/api/v1/chat/completions`, model `openrouter/free`. Free models allow 20 requests per minute and 50 requests per day until the account has purchased credits. [FAQ](https://openrouter.ai/docs/faq), [limits](https://openrouter.ai/docs/api_reference/limits).
- Groq chat completions: `https://api.groq.com/openai/v1/chat/completions`, model `openai/gpt-oss-20b`. Groq’s deprecation log shut down `llama-3.1-8b-instant` and `llama-3.3-70b-versatile` for free and developer tiers on 16 August 2026 and recommends `openai/gpt-oss-20b`. [Deprecations](https://console.groq.com/docs/deprecations), [rate limits](https://console.groq.com/docs/rate-limits).

Kafka and Airflow were checked against the December 2026 docs: Apache Kafka 4.4.0 KRaft Docker image, and Airflow 3.4.1 `CronDataIntervalTimetable` plus `airflow backfill create`. [Kafka Docker](https://kafka.apache.org/44/getting-started/docker/), [Airflow timetables](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html), [Airflow backfill](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html).

## Design decisions

These are the choices that make the gateway usable under load, not just correct on a single curl.

**Hashed team keys.** Relay stores SHA-256 of the key. A database leak does not hand over usable credentials.

**Token bucket, written as Lua.** A product burst should be allowed up to the bucket size, then paced by the refill rate. Doing that in application memory fails as soon as two workers share a team. Redis runs the refill and the take as one script, so a parallel burst cannot all spend the last token.

**Daily budget on a Redis counter.** The key is `relay:budget:{team_id}:{YYYY-MM-DD}` with an expiry past the UTC day. Relay reserves the estimate before the provider call and corrects the count afterwards. Parallel requests serialize on that Lua reserve, so the team cannot overspend the daily cap. PostgreSQL, Kafka, and Airflow are reporting stores.

**Retries with a short list.** Timeouts, 429, and 5xx can recover. A 400 will fail again. Retrying a 400 wastes the timeout budget and hides a client bug.

**Circuit breaker.** After repeated failures the breaker opens and Relay skips that provider. After a cooldown it sends one probe. A success closes the circuit. A failure opens it again. That is how a retry loop stops making an outage worse.

**Fail closed on Redis.** Skipping the limiter during a Redis outage would let a noisy team drain the provider quota. Relay returns 503 until Redis answers.

**Event sink switch.** `EVENT_SINK=db` writes the log in process. `EVENT_SINK=kafka` publishes one event per request after the response path has the result. Kafka publish is fire-and-forget from the handler’s point of view: a broker outage increments a dropped-event counter and the client still gets the model answer.

**Consumer commits after the write.** The log consumer disables auto-commit, inserts into PostgreSQL, ignores a duplicate `request_id`, and commits the offset only after that write. A malformed payload goes to `relay.requests.dlq`.

**Hourly tables from the closed interval.** The Airflow DAG uses `CronDataIntervalTimetable("@hourly")` so each run covers one finished hour. The tasks upsert that hour from `request_logs`. A quality check fails the run if the hourly totals disagree with the source logs. The same SQL is safe to rerun.

**Mock providers in the same path.** Load tests and failover drills run against a mock that can be slowed or failed on purpose. The same gateway code serves Gemini, OpenRouter, and Groq when keys are present.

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
| p95 with db vs kafka sink | mock | Same 40-row Azure replay: db sink p95 **36.0 ms** (40/40). Kafka sink p95 **41.8 ms** (40/40). | `results/event_pipeline.json` |
| Consumer lag | mock | After the Kafka replay the consumer had already caught up: lag **0**. With the consumer stopped, 20 more successful requests produced lag **20**. After restart, lag **0**. | `results/event_pipeline.json` |
| Events lost or duplicated after killing the consumer | mock | Those 20 request IDs: **0 lost**, **0 duplicated** after the consumer came back. | `results/event_pipeline.json` |
| Gateway while Kafka is down | mock | Chat returned **200**, `/health` returned **200**, `dropped_events` moved from **2** to **3**. | `results/kafka_down.json` |
| Real latency and error rate per provider | real / Gemini | Dolly sample through Relay: **4/4** successes on `gemini-3.5-flash-lite`. p50 **1338.9 ms**, p95 **3840.7 ms**. One earlier Relay chat took **1293.0 ms**. Direct `gemini-4-hydrogen` returned 503; `gemini-4-neon` returned 429. | `results/real_provider_samples.json` |

What the numbers say:

- The gateway adds under 9 ms at p95 on this machine, on top of a mock that already sleeps about 25 ms.
- Failover is the difference between a 60.5% success rate and a 100% success rate when 40% of primary calls fail and retries are off.
- With retries left on, many of those failures never reach the backup. The 91.5% → 100% gap is smaller, and that is the honest production-shaped result.
- The rate limiter matched the configured ceiling on a 30-way burst.
- Throughput flattened near 700 rps here. The mock’s 25 ms sleep dominates that ceiling. This is a laptop measurement, not a provider-network SLA.
- Kafka mode kept the same 40/40 replay success rate. p95 was 41.8 ms against 36.0 ms with the db sink on this run.
- Stopping the consumer built a lag of 20. Restarting it stored all 20 rows with no duplicates.

A longer note on sourcing, cleaning, and the rest of the design is in `CONTEXT.md`.

## Limitations

- One region, no streaming.
- Circuit breaker state lives in process memory.
- The pre-call token estimate can reserve more or less than the final usage. The Redis counter is corrected after the provider returns.
- Mock answers measure the gateway, not model quality.
- Free provider quotas are too small for load tests, which is why the ramp stays on the mock.
- Kafka mode makes the request log eventually consistent. `GET /v1/requests/{id}` waits on the consumer.
- Airflow standalone in Compose is a local scheduler, not a production cluster.

## Data credits

- Azure LLM inference trace 2023, CC-BY. Patel et al., “Splitwise: Efficient generative LLM inference using phase splitting,” ISCA 2024. Token counts drive mock replay. The trace has no prompt text.
- [databricks-dolly-15k](https://huggingface.co/datasets/databricks/databricks-dolly-15k), CC BY-SA 3.0. Human-written prompts for real-provider samples.

`python scripts/download_data.py` fetches both. The files stay in `data/` and stay out of Git.

## Tests and benchmarks

```bash
docker compose up -d postgres redis kafka
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pytest -q
python scripts/download_data.py
python scripts/replay_trace.py
python scripts/benchmark.py
python scripts/event_pipeline_benchmark.py
python scripts/run_hourly_rollups.py --hours 3
```

CI runs the same pytest suite, starts Kafka for the consumer tests, and scans for secrets on every push. Existing gateway tests keep `EVENT_SINK=db` so a request log is readable as soon as the chat call returns.

## Stack

Python, FastAPI, Redis, PostgreSQL, Kafka, Airflow, pytest, Docker Compose, GitHub Actions. Dashboard is one HTML page with charts over the request log.
