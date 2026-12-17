# Relay project context

This note is the long form of the project: why Relay exists, what a request does, how the data was sourced and cleaned, and which measured results are in the repo. Numbers below come from files in `results/`. If a figure is missing from those files, it is not claimed here.

## Why this project

Teams adding chat, search, or a copilot usually start by calling one model provider from the application. That works until a second team shares the key, a burst hits a free-tier 429, or the provider times out during a demo. At that point nobody can answer four operational questions:

1. Which team spent the tokens?
2. Which provider actually answered?
3. Why did this request fail, and what was tried?
4. What did usage look like for the last hour, after a job rerun?

Relay is a small LLM gateway that owns those questions. The client keeps an OpenAI-style chat contract. The server keeps the keys, the limits, the failover path, and the audit trail.

The build follows `PROJECT_SPEC.md`: FastAPI, Redis, PostgreSQL, pytest, Docker Compose, public traces, and measured results. The later event-pipeline pass added Kafka, a log consumer, hourly Airflow rollups, and a Redis daily budget that stays correct when the consumer is stopped.

## What Relay does

An application sends `POST /v1/chat/completions` with a team bearer token. Relay:

- rejects a missing or unknown key
- applies a per-team Redis token-bucket rate limit
- reserves estimated tokens against that team’s daily budget
- calls providers in order, with retries on timeout, 429, and 5xx
- skips a provider whose circuit breaker is open
- corrects the budget with the usage the provider returned
- emits one event for the request
- returns OpenAI-format JSON plus `X-Request-Id`, `X-Relay-Provider`, and `X-Relay-Failover`

Supporting endpoints:

- `GET /health` — Postgres and Redis
- `GET /metrics` — circuits, mock settings, log totals, event sink, dropped Kafka events
- `GET /dashboard` — charts over the request log
- `GET /v1/requests/{id}` — one stored row for that team
- `POST /internal/teams`, `/internal/mock`, `/internal/providers` — admin controls used by tests and drills

Providers in this repo:

- Gemini, through the OpenAI-compatible endpoint, when `GEMINI_API_KEY` is set
- OpenRouter and Groq, when those keys are set
- `mock` and `mock_backup`, which can be slowed or failed on purpose

Default model IDs checked against vendor docs in December 2026 are in the README. The live Gemini sample used `gemini-3.5-flash-lite` after `gemini-4-hydrogen` returned 503 and `gemini-4-neon` returned 429.

## Request path

```text
client
  -> hash API key, load team
  -> Redis token bucket (Lua)
  -> Redis daily budget reserve (Lua, team + UTC day, expiry)
  -> provider order with retries and circuit breaker
  -> Redis budget settle or refund
  -> event: Postgres now, or Kafka relay.requests keyed by team_id
  -> OpenAI JSON + request id
```

Rate-limit Lua and daily-budget Lua are separate. Both stay on Redis because two workers can share a team. Live limit checks never read Kafka offsets or Airflow tables. Those stores are for the audit trail and hourly reporting.

The budget key is `relay:budget:{team_id}:{YYYY-MM-DD}`. The reserve script adds the estimate only if `used + estimate` stays within the team’s daily cap. After the provider returns, Relay applies `actual - reserved`. A failed provider call refunds the reservation. The key expires after the UTC day plus one hour so a late settle still lands and yesterday’s counter then disappears.

`EVENT_SINK=db` writes the request row in the handler. Tests and the free Render blueprint use this mode so `GET /v1/requests/{id}` works immediately and the process does not need Kafka.

`EVENT_SINK=kafka` publishes after the gateway already has the provider result. The handler schedules the publish and returns. If the broker is down, Relay increments `dropped_events` and still returns the chat response. `/health` stays tied to Postgres and Redis so a Kafka outage does not take the gateway out of rotation.

## Kafka consumer

Compose runs Apache Kafka `4.4.0` in KRaft combined mode (`broker,controller`). Host tools use `localhost:9092`. Containers use `kafka:19092`. That dual-listener layout matches the official Kafka Docker single-node example.

The consumer:

- reads `relay.requests` with `enable_auto_commit=False`
- writes PostgreSQL
- ignores a duplicate `request_id` through a unique index and `ON CONFLICT DO NOTHING`
- commits the offset only after the write
- sends a payload that is not valid Relay JSON to `relay.requests.dlq`

At-least-once delivery plus the unique request id is what keeps a consumer restart from duplicating rows.

## Hourly Airflow tables

`dags/relay_hourly_rollups.py` is an Airflow 3.4.1 DAG. Airflow 3 treats a bare `@hourly` cron as a trigger timetable with a zero-width interval. This DAG sets `CronDataIntervalTimetable("@hourly")` so each run covers one closed hour: `data_interval_start` is the hour start, and the run is created when that hour ends.

Tasks:

1. Upsert `hourly_team_usage` and `hourly_provider_health` from `request_logs` for that hour only.
2. Delete rollup rows for teams or providers that no longer appear in that hour.
3. Fail the run if usage request counts, token sums, or provider request counts disagree with the source logs, or if any count is negative.

The same SQL lives in `app/rollups.py` and can be run with `python scripts/run_hourly_rollups.py`. A second run of the same hour overwrites the same primary key, so the totals stay put. Local Compose starts Airflow with `--profile airflow`. Standalone Airflow is a development scheduler.

Measured locally on 17 December 2026: the DAG imported with 0 errors, and the scheduled run for the 10:00–11:00 UTC interval finished `success` on both `build_hourly_tables` and `data_quality`. A later rerun of the 11:00 UTC hour through `scripts/run_hourly_rollups.py` returned the same totals twice: 381 requests and 93,325 tokens, with quality checks passing (`results/hourly_rollup_rerun.json`).

## Data: source, download, cleaning

Two public datasets are downloaded by `scripts/download_data.py`. Raw files stay in `data/` and are gitignored. `data/manifest.json` records the URLs and byte sizes from the download that produced the local copies.

### Azure LLM inference trace 2023

- Source: Azure Public Dataset, conversation and code splits
- License: CC-BY
- Credit: Patel et al., “Splitwise: Efficient generative LLM inference using phase splitting,” ISCA 2024
- Local conversation file: 19,366 rows, columns `TIMESTAMP`, `ContextTokens`, `GeneratedTokens`
- Local code file: 8,819 rows, same columns
- Conversation `ContextTokens` range in the downloaded file: 2 to 14,050
- Conversation `GeneratedTokens` range: 7 to 1,000

The trace has timestamps and token counts. It has no prompt text and no model answers. Relay does not invent those fields.

Cleaning and use for replay:

1. Read the CSV with the header row as given. No rows are dropped for missing prompts, because prompts are absent by design.
2. Take the first N rows (`--limit`, 40 for the stored replay).
3. Parse `ContextTokens` and `GeneratedTokens` as numbers.
4. Build a dummy prompt of `"tok"` repeated `min(ContextTokens, 512)` times. That keeps the mock call in the same size band as the trace without claiming the dummy text is the original prompt.
5. Set `max_tokens` to `max(1, min(GeneratedTokens, 128))` so a single replay row cannot ask the mock for an unbounded completion.
6. Send the call through Relay and record status, client-side latency, provider header, and request id.

The mock still sleeps for its configured latency. Replay therefore measures the gateway plus the mock, not Azure production latency. The original timestamps are not used as a real-time arrival process in the stored 40-row runs; those runs are sequential.

### databricks-dolly-15k

- Source: Hugging Face `databricks/databricks-dolly-15k`
- License: CC BY-SA 3.0
- Local file: 15,011 JSON lines with `instruction`, `context`, `response`, and `category`
- Empty `instruction` rows in that file: 0

Cleaning and use for real-provider samples:

1. Read JSONL in file order.
2. Keep `instruction` after strip.
3. Skip a blank instruction.
4. Take the first N prompts (`scripts/collect_real_samples.py` defaults to 4).
5. Truncate the prompt to 500 characters before the Relay call, and store a 200-character preview in the result row.
6. Send `max_tokens=64`.

The stored Gemini sample used the first four Dolly instructions. OpenRouter and Groq were not called in that sample because those keys were empty.

### Gateway logs

Latency, errors, failovers, and token counts in the dashboard and hourly tables come from Relay’s own `request_logs`. Kafka mode writes those rows from the consumer. Airflow reads only that table. No extra cleaning job rewrites historical logs; rollups recompute an hour from whatever rows exist in that hour.

## Measured results

Machine for the mock load tests: Apple M5, 10 CPUs, macOS arm64, Python 3.12.13 (`results/summary.json`).

| Measure | Result | File |
| --- | --- | --- |
| Gateway overhead | p50 +8.16 ms, p95 +8.90 ms | `results/summary.json` |
| Peak throughput | 700.8 successful requests/s at 64 workers | `results/summary.json` |
| Fallback, retries off, fail rate 0.4 | 60.5% without fallback, 100% with fallback | `results/fallback_no_retries.json` |
| Fallback, retries on | 91.5% without fallback, 100% with fallback | `results/benchmark.json` |
| Rate limit burst | 8 passed, 22 limited, rpm 8, burst 30 | `results/benchmark.json` |
| Recovery after re-enable | 0.032 s, backup 8/8 while primary was disabled | `results/benchmark.json` |
| Azure replay, earlier db-path run | 40/40, p50 35.8 ms, p95 39.1 ms | `results/trace_replay_summary.json` |
| Azure replay, db sink | 40/40, p50 34.6 ms, p95 36.0 ms | `results/event_pipeline.json` |
| Azure replay, kafka sink | 40/40, p50 31.4 ms, p95 41.8 ms | `results/event_pipeline.json` |
| Consumer lag after that kafka replay | 0 | `results/event_pipeline.json` |
| Consumer stopped, 20 more successes | lag 20, 0 rows stored yet | `results/event_pipeline.json` |
| After consumer restart | 20/20 stored, 0 lost, 0 duplicated, lag 0 | `results/event_pipeline.json` |
| Kafka stopped | chat 200, health 200, dropped_events 2 → 3 | `results/kafka_down.json` |
| Gemini Dolly sample | 4/4, p50 1338.9 ms, p95 3840.7 ms | `results/real_provider_samples.json` |
| Hourly rollup rerun, 11:00 UTC | 381 requests and 93,325 tokens on both runs | `results/hourly_rollup_rerun.json` |

The two Azure replay files were collected at different times, so their p95 values are not a controlled A/B of the same process. The db-versus-kafka pair in `results/event_pipeline.json` is the controlled comparison: same 40 rows, same mock, same machine, two sinks.

## How to run it

```bash
cp .env.example .env
docker compose up --build
```

Optional Airflow:

```bash
docker compose --profile airflow up --build
```

Tests expect local Postgres and Redis. Kafka tests run when `localhost:9092` is open. Existing chat tests keep `EVENT_SINK=db`.

```bash
docker compose up -d postgres redis kafka
pytest -q
python scripts/download_data.py
python scripts/event_pipeline_benchmark.py
```

The parallel budget test stops the Compose consumer if it is running, then sends 16 overlapping requests against a small daily cap and checks that Redis usage stays within the budget.

## Repository map

| Path | Role |
| --- | --- |
| `app/main.py` | HTTP API and request path |
| `app/rate_limit.py` | Redis token bucket |
| `app/budget.py` | Redis daily budget |
| `app/gateway.py` | Provider order, retries, failover |
| `app/events.py` | `EVENT_SINK` db or kafka |
| `app/consumer.py` | Kafka consumer and dead-letter path |
| `app/rollups.py` | Idempotent hourly SQL and quality checks |
| `dags/relay_hourly_rollups.py` | Airflow DAG |
| `scripts/download_data.py` | Fetch Azure traces and Dolly |
| `scripts/replay_trace.py` | Azure token-size replay |
| `scripts/event_pipeline_benchmark.py` | db vs kafka p95, lag, loss, duplicates |
| `results/` | Raw measured output |
| `README.md` | Short product and results page |
| `PROJECT_SPEC.md` | Original build spec |

Secrets belong in `.env`, which is gitignored. `.env.example` is the public template.

## What this build leaves out

Streaming, multi-region deploy, a shared circuit breaker in Redis, Prometheus, and Grafana are outside this repo. Circuit state is in process memory. The token estimate is a reservation, then a correction. Mock results describe the gateway. They do not score model quality.

Airflow Compose uses the official standalone command for local runs. Kafka Compose uses one combined KRaft node. Both are enough to show the contracts: closed hourly intervals, upsert reruns, manual consumer commits, and a gateway that keeps serving when the broker is down.
