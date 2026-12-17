# Relay: LLM Gateway Build Spec for Cursor

Sri Nithya Jangam · December 2026

Relay is one API that apps call instead of calling an AI provider directly. It limits each team’s usage, switches to a backup provider when one fails, and records what happened. This is a proof of concept aimed at backend and SWE roles, built to run on free tiers.

## Kickoff prompt

Save this spec in an empty folder as `PROJECT_SPEC.md`, open it in Cursor and paste:

> Read PROJECT\_SPEC.md fully. Build it one phase at a time. After each phase, run the tests, show me how to verify it, explain the key code in simple words, commit, and wait for my approval. Check current official docs for provider APIs, model IDs and free limits. Never invent a result or a metric. Every number in the README must come from a file in `results/`. Never commit secrets.

## What companies look for

These come from a few current postings, not a full survey. Read the ones you apply to as well.

| Asked for | Where Relay shows it |
| --- | --- |
| Backend language, REST APIs, distributed systems ([new grad posting](https://simplify.jobs/p/5b58ae21-c56b-47a7-92cd-cfae937732a1/Software-Engineer--New-Grad)) | Python FastAPI service with failover across providers |
| SQL and Redis ([same posting](https://simplify.jobs/p/5b58ae21-c56b-47a7-92cd-cfae937732a1/Software-Engineer--New-Grad)) | Request logs and budgets in PostgreSQL, rate limits in Redis |
| Docker and CI/CD (preferred in the same posting) | Docker Compose and GitHub Actions |
| gRPC or REST services, cloud, containers ([Bangalore listings](https://freehire.me/jobs/software-engineer-new-grad-2027-anysphere-inc-doing-business-as-cursor-dkqgagw5)) | A deployed, containerised API |
| Testing, debugging, documentation | pytest suite, request tracing by ID, clear README |

A project helps a resume get noticed but cannot promise a shortlist. Keep practising data structures and CS basics for the coding rounds.

## What to build

One request goes through these steps:

1. Check the team’s API key (stored hashed).
2. Apply a Redis token-bucket rate limit, written as an atomic Lua script.
3. Check the team’s daily token budget.
4. Call the first provider with a timeout. Retry 429 and 5xx errors with backoff. Do not retry bad requests.
5. If it still fails, move to the next provider. A circuit breaker skips a provider that keeps failing.
6. Log provider, latency, tokens and outcome under a request ID.

**Endpoints:** `POST /v1/chat/completions` in OpenAI format, `GET /health`, `GET /metrics`, `GET /dashboard`.

**Stack:** Python, FastAPI, Redis, PostgreSQL, pytest, Docker Compose. The dashboard is one HTML page with charts.

**Providers:** OpenRouter free models first, Groq’s free tier as backup (a second free key), and a mock provider that can be told to be slow or fail.

**Left out to keep it easy:** streaming, Go, Grafana, Prometheus server, OpenTelemetry, user sign-up.

## Real data

| Data | Source | Use |
| --- | --- | --- |
| Real production traffic timing and token counts | [Azure LLM inference trace 2023](https://raw.githubusercontent.com/Azure/AzurePublicDataset/master/AzureLLMInferenceDataset2023.md), CC-BY | Replay realistic load against the mock provider |
| Real human-written prompts | [databricks-dolly-15k](https://huggingface.co/datasets/databricks/databricks-dolly-15k), CC BY-SA 3.0 | Send a small sample to real providers |
| Latency, errors and failovers | Your own request logs | Dashboard and results |

The Azure trace has token counts but no prompt text. Cursor should write a download script, keep the data out of Git and credit both sources in the README.

OpenRouter’s free models allow [50 requests a day](https://openrouter.ai/docs/faq) without buying credits. So run load tests only on the mock, and collect real-provider samples over several days.

## Build phases

1. **Gateway.** API, team keys, one real provider, request logging. Done when a curl request returns an answer and appears in the database.
2. **Reliability.** Backup provider, retries, circuit breaker. Done when disabling the first provider still returns answers.
3. **Limits.** Token bucket and daily budgets. Done when parallel requests cannot exceed the limit.
4. **Proof.** Tests, data download, trace replay, benchmarks, dashboard.
5. **Ship.** CI, deployment, README, GitHub push.

## Results to report

Cursor writes a benchmark script that saves raw output to `results/` and fills this table. Label each row as mock or real provider.

| Measure | How to test |
| --- | --- |
| Delay added by the gateway (p50, p95) | Same mock calls, direct and through Relay |
| Requests handled per second | Raise load until errors or delays climb, and note the machine used |
| Success rate with and without fallback | Make the mock fail a set share of calls |
| Rate limit accuracy | Send parallel bursts and count how many pass |
| Time to recover | Turn the first provider off during a run |
| Real latency and error rate per provider | Dolly sample over several days |

Report weak results too, and say what you would fix.

## GitHub and README

Cursor can run these after you sign in once with `gh auth login`:

- Add `.gitignore`, `.env.example` and an MIT licence.
- Scan the files and Git history for keys before pushing.
- Run `gh repo create relay-llm-gateway --public --source=. --push`.
- Check that the CI run passes on GitHub.

The README should cover, in this order: one-line summary, live link, architecture diagram (Mermaid), quickstart with `docker compose up`, example request, design decisions, results table, limitations and data credits.

## Who does what

**Cursor:** code, tests, Docker files, CI, data scripts, benchmarks, charts, dashboard, README, commits and the push.

**You:** install Git, the GitHub CLI and Docker; create OpenRouter, Groq, [Upstash](https://upstash.com/docs/redis/overall/billing) (Redis), [Neon](https://neon.com) (PostgreSQL) and Render accounts; put keys in `.env` and Render settings; sign in to GitHub; check every number. Do not paste keys into the chat.

Render’s free service [sleeps after 15 idle minutes](https://dev.to/hpoyrazk/where-to-host-a-streamlit-app-in-2026-so-it-does-not-sleep-community-cloud-vs-hugging-face-spaces-33mg) and takes about a minute to wake, so say so beside the live link. Use a demo key with a small budget for visitors.

## Resume and interviews

Fill these only with measured values:

- Built an LLM gateway in FastAPI with provider failover and circuit breaking, raising success rate from \[X\]% to \[Y\]% under injected failures.
- Implemented atomic Redis token-bucket limits and team budgets, adding \[N\] ms p95 delay at \[R\] requests per second on a mock provider.

Be ready to explain why a token bucket, when a retry makes things worse, how the circuit breaker reopens, what happens if Redis goes down, and why you built this instead of using LiteLLM.
