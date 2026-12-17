"""Replay the Azure conversation trace for db vs kafka sinks and record lag / loss."""

from __future__ import annotations

import argparse
import csv
import json
import os
import signal
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

def dummy_prompt(token_count: int) -> str:
    n = max(1, min(token_count, 512))
    return " ".join(["tok"] * n)


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (p / 100) * (len(ordered) - 1)
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    weight = rank - low
    return ordered[low] * (1 - weight) + ordered[high] * weight


def load_rows(path: Path, limit: int) -> list[dict]:
    rows = []
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for i, row in enumerate(reader):
            if i >= limit:
                break
            rows.append(row)
    return rows


def wait_health(base_url: str, timeout_s: float = 30) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            response = httpx.get(f"{base_url}/health", timeout=2.0)
            if response.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"API at {base_url} did not become healthy")


def start_api(env: dict[str, str], port: int) -> subprocess.Popen:
    merged = os.environ.copy()
    merged.update(env)
    log_path = ROOT / "results" / f"bench_api_{port}.log"
    log_handle = log_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(port)],
        cwd=ROOT,
        env=merged,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
    )
    proc._relay_log = log_handle  # type: ignore[attr-defined]
    return proc


def stop_proc(proc: subprocess.Popen | None) -> None:
    if proc is None:
        return
    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def replay(base_url: str, api_key: str, rows: list[dict]) -> dict:
    headers = {"Authorization": f"Bearer {api_key}"}
    results = []
    with httpx.Client(timeout=30.0) as client:
        for row in rows:
            context_tokens = int(float(row["ContextTokens"]))
            generated = int(float(row["GeneratedTokens"]))
            payload = {
                "model": "relay-replay",
                "messages": [{"role": "user", "content": dummy_prompt(context_tokens)}],
                "max_tokens": max(1, min(generated, 128)),
            }
            t0 = time.perf_counter()
            response = client.post(f"{base_url}/v1/chat/completions", headers=headers, json=payload)
            results.append(
                {
                    "status_code": response.status_code,
                    "latency_ms": (time.perf_counter() - t0) * 1000,
                    "request_id": response.headers.get("X-Request-Id"),
                    "provider": response.headers.get("X-Relay-Provider"),
                }
            )
    ok = [r for r in results if r["status_code"] == 200]
    latencies = [r["latency_ms"] for r in ok]
    return {
        "rows_replayed": len(results),
        "successes": len(ok),
        "errors": len(results) - len(ok),
        "p50_ms": percentile(latencies, 50),
        "p95_ms": percentile(latencies, 95),
        "mean_ms": statistics.mean(latencies) if latencies else None,
        "request_ids": [r["request_id"] for r in results if r["request_id"]],
        "rows": results,
    }


def docker(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True)


def postgres_counts(request_ids: list[str]) -> dict:
    if not request_ids:
        return {"stored": 0, "duplicates": 0, "missing": 0}
    ids = ",".join(f"'{rid}'" for rid in request_ids)
    sql = f"""
    SELECT request_id::text, COUNT(*) AS n
    FROM request_logs
    WHERE request_id IN ({ids})
    GROUP BY request_id;
    """
    result = subprocess.run(
        ["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "relay", "-d", "relay", "-t", "-A", "-F", ",", "-c", sql],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    counts = {}
    for line in result.stdout.splitlines():
        if not line.strip():
            continue
        request_id, n = line.split(",")
        counts[request_id] = int(n)
    stored = sum(1 for rid in request_ids if counts.get(rid, 0) >= 1)
    duplicates = sum(max(0, counts.get(rid, 0) - 1) for rid in request_ids)
    missing = sum(1 for rid in request_ids if counts.get(rid, 0) == 0)
    return {"stored": stored, "duplicates": duplicates, "missing": missing, "by_id": counts}


async def measure_lag() -> dict:
    from app.consumer import consumer_lag

    return await consumer_lag("localhost:9092", "relay.requests", "relay-log-writer")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--trace", default=str(ROOT / "data" / "AzureLLMInferenceTrace_conv.csv"))
    parser.add_argument("--limit", type=int, default=40)
    parser.add_argument("--kill-limit", type=int, default=20)
    parser.add_argument("--api-key", default="relay_demo_local_only")
    parser.add_argument("--out", default=str(ROOT / "results" / "event_pipeline.json"))
    args = parser.parse_args()

    subprocess.run(
        ["docker", "compose", "exec", "-T", "redis", "redis-cli", "EVAL",
         "local keys = redis.call('KEYS', 'relay:budget:*'); for i=1,#keys do redis.call('DEL', keys[i]) end; return #keys",
         "0"],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    rows = load_rows(Path(args.trace), args.limit)
    kill_rows = load_rows(Path(args.trace), args.kill_limit)
    common_env = {
        "DATABASE_URL": "postgresql://relay:relay@localhost:5432/relay",
        "REDIS_URL": "redis://localhost:6379/0",
        "ENABLE_MOCK": "true",
        "PROVIDER_ORDER": "mock,mock_backup",
        "OPENROUTER_API_KEY": "",
        "GROQ_API_KEY": "",
        "GEMINI_API_KEY": "",
        "MOCK_LATENCY_MS": "25",
        "MOCK_FAIL_RATE": "0",
        "RELAY_DEMO_API_KEY": args.api_key,
        "KAFKA_BOOTSTRAP_SERVERS": "localhost:9092",
        "DEFAULT_RATE_LIMIT_RPM": "200",
        "DEFAULT_DAILY_TOKEN_BUDGET": "2000000",
    }

    db_proc = start_api({**common_env, "EVENT_SINK": "db"}, 18080)
    try:
        wait_health("http://127.0.0.1:18080")
        db_replay = replay("http://127.0.0.1:18080", args.api_key, rows)
    finally:
        stop_proc(db_proc)

    docker("start", "consumer")
    kafka_proc = start_api({**common_env, "EVENT_SINK": "kafka"}, 18081)
    try:
        wait_health("http://127.0.0.1:18081")
        kafka_replay = replay("http://127.0.0.1:18081", args.api_key, rows)
        import asyncio

        lag_after_replay = asyncio.run(measure_lag())
        time.sleep(1.5)
        deadline = time.time() + 20
        stored = postgres_counts(kafka_replay["request_ids"])
        while stored["missing"] and time.time() < deadline:
            time.sleep(0.4)
            stored = postgres_counts(kafka_replay["request_ids"])
        lag_after_catchup = asyncio.run(measure_lag())
    finally:
        stop_proc(kafka_proc)

    docker("stop", "consumer")
    kafka_proc = start_api({**common_env, "EVENT_SINK": "kafka"}, 18081)
    try:
        wait_health("http://127.0.0.1:18081")
        import asyncio

        lag_before_kill_run = asyncio.run(measure_lag())
        killed = replay("http://127.0.0.1:18081", args.api_key, kill_rows)
        time.sleep(1.0)
        lag_while_stopped = asyncio.run(measure_lag())
        before_restart = postgres_counts(killed["request_ids"])
    finally:
        stop_proc(kafka_proc)

    docker("start", "consumer")
    deadline = time.time() + 25
    after_restart = postgres_counts(killed["request_ids"])
    while after_restart["missing"] and time.time() < deadline:
        time.sleep(0.4)
        after_restart = postgres_counts(killed["request_ids"])
    import asyncio

    lag_after_restart = asyncio.run(measure_lag())

    summary = {
        "collected_at": datetime.now(timezone.utc).isoformat(),
        "label": "mock",
        "source": "Azure LLM inference trace 2023, conversation split",
        "rows_replayed": args.limit,
        "db": {
            "event_sink": "db",
            "successes": db_replay["successes"],
            "errors": db_replay["errors"],
            "p50_ms": db_replay["p50_ms"],
            "p95_ms": db_replay["p95_ms"],
            "mean_ms": db_replay["mean_ms"],
        },
        "kafka": {
            "event_sink": "kafka",
            "successes": kafka_replay["successes"],
            "errors": kafka_replay["errors"],
            "p50_ms": kafka_replay["p50_ms"],
            "p95_ms": kafka_replay["p95_ms"],
            "mean_ms": kafka_replay["mean_ms"],
            "consumer_lag_after_replay": lag_after_replay,
            "consumer_lag_after_catchup": lag_after_catchup,
            "postgres_after_catchup": {k: stored[k] for k in ("stored", "duplicates", "missing")},
        },
        "consumer_killed": {
            "rows_replayed": args.kill_limit,
            "successes": killed["successes"],
            "lag_before": lag_before_kill_run,
            "lag_while_consumer_stopped": lag_while_stopped,
            "postgres_while_stopped": {k: before_restart[k] for k in ("stored", "duplicates", "missing")},
            "postgres_after_restart": {k: after_restart[k] for k in ("stored", "duplicates", "missing")},
            "events_lost": after_restart["missing"],
            "events_duplicated": after_restart["duplicates"],
            "lag_after_restart": lag_after_restart,
        },
        "db_rows": db_replay["rows"],
        "kafka_rows": kafka_replay["rows"],
        "killed_rows": killed["rows"],
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    compact = {
        "db_p95_ms": summary["db"]["p95_ms"],
        "kafka_p95_ms": summary["kafka"]["p95_ms"],
        "consumer_lag_after_replay": lag_after_replay.get("lag"),
        "events_lost": after_restart["missing"],
        "events_duplicated": after_restart["duplicates"],
    }
    print(json.dumps(compact, indent=2))


if __name__ == "__main__":
    main()
