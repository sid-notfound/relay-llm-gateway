"""Run mock-provider benchmarks and write raw results to results/."""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]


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


def _cpu_brand() -> str:
    try:
        import subprocess

        return subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
    except Exception:
        return platform.processor() or "unknown"


def machine_info() -> dict:
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "cpu_brand": _cpu_brand(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
        "uname": platform.uname()._asdict(),
    }


def post_chat(client: httpx.Client, url: str, headers: dict, payload: dict) -> dict:
    t0 = time.perf_counter()
    try:
        response = client.post(url, headers=headers, json=payload)
        return {
            "status_code": response.status_code,
            "latency_ms": (time.perf_counter() - t0) * 1000,
            "provider": response.headers.get("X-Relay-Provider"),
            "failover": response.headers.get("X-Relay-Failover"),
        }
    except httpx.HTTPError as exc:
        return {
            "status_code": 0,
            "latency_ms": (time.perf_counter() - t0) * 1000,
            "error": str(exc),
        }


def sequential(client, url, headers, payload, n) -> list[dict]:
    return [post_chat(client, url, headers, payload) for _ in range(n)]


def parallel(url, headers, payload, n, workers) -> list[dict]:
    rows = []
    with httpx.Client(timeout=30.0) as client:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(post_chat, client, url, headers, payload) for _ in range(n)]
            for future in as_completed(futures):
                rows.append(future.result())
    return rows


def summarize_latencies(rows: list[dict]) -> dict:
    ok = [r["latency_ms"] for r in rows if r.get("status_code") == 200]
    return {
        "requests": len(rows),
        "successes": len(ok),
        "errors": len(rows) - len(ok),
        "p50_ms": percentile(ok, 50),
        "p95_ms": percentile(ok, 95),
        "mean_ms": statistics.mean(ok) if ok else None,
        "raw_latency_ms": ok,
    }


def admin_post(client, base, token, path, body):
    response = client.post(f"{base}{path}", headers={"X-Admin-Token": token}, json=body)
    response.raise_for_status()
    return response.json()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--api-key", default=os.environ.get("RELAY_DEMO_API_KEY", "relay_demo_local_only"))
    parser.add_argument("--admin-token", default=os.environ.get("RELAY_ADMIN_TOKEN", "relay_admin_local_only"))
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    headers = {"Authorization": f"Bearer {args.api_key}"}
    payload = {
        "model": "relay-bench",
        "messages": [{"role": "user", "content": "Benchmark prompt for Relay gateway overhead."}],
        "max_tokens": 16,
    }

    out: dict = {
        "collected_at": datetime.now(timezone.utc).isoformat(),
        "provider": "mock",
        "machine": machine_info(),
        "base_url": base,
    }

    with httpx.Client(timeout=30.0) as client:
        health = client.get(f"{base}/health")
        health.raise_for_status()
        admin_post(client, base, args.admin_token, "/internal/providers", {"disabled": []})
        admin_post(
            client,
            base,
            args.admin_token,
            "/internal/mock",
            {"target": "mock", "force_fail": False, "fail_rate": 0, "latency_ms": 25, "slow_ms": 0, "enabled": True},
        )
        admin_post(
            client,
            base,
            args.admin_token,
            "/internal/mock",
            {"target": "mock_backup", "force_fail": False, "fail_rate": 0, "latency_ms": 15, "enabled": True},
        )

        # Warmup
        sequential(client, f"{base}/v1/chat/completions", headers, payload, 5)
        sequential(client, f"{base}/mock/v1/chat/completions", headers, payload, 5)

        direct = sequential(client, f"{base}/mock/v1/chat/completions", headers, payload, 40)
        through = sequential(client, f"{base}/v1/chat/completions", headers, payload, 40)
        direct_sum = summarize_latencies(direct)
        through_sum = summarize_latencies(through)
        added = None
        if direct_sum["p50_ms"] is not None and through_sum["p50_ms"] is not None:
            added = {
                "p50_ms": through_sum["p50_ms"] - direct_sum["p50_ms"],
                "p95_ms": (through_sum["p95_ms"] or 0) - (direct_sum["p95_ms"] or 0),
            }
        out["gateway_overhead"] = {
            "label": "mock",
            "direct_mock": direct_sum,
            "through_relay": through_sum,
            "added_delay_ms": added,
        }

        # Throughput ramp
        ramp = []
        for workers, n in [(1, 20), (4, 40), (8, 80), (16, 80), (32, 96), (64, 128), (128, 128)]:
            t0 = time.perf_counter()
            rows = parallel(f"{base}/v1/chat/completions", headers, payload, n, workers)
            wall = time.perf_counter() - t0
            ok = [r for r in rows if r["status_code"] == 200]
            ramp.append(
                {
                    "workers": workers,
                    "requests": n,
                    "wall_s": wall,
                    "rps": (len(ok) / wall) if wall else None,
                    "successes": len(ok),
                    "errors": len(rows) - len(ok),
                    "p95_ms": percentile([r["latency_ms"] for r in ok], 95),
                    "status_counts": {
                        str(code): sum(1 for r in rows if r["status_code"] == code)
                        for code in sorted({r["status_code"] for r in rows})
                    },
                }
            )
        out["throughput"] = {"label": "mock", "ramp": ramp}

        # Fallback success rate at a set mock fail share
        fail_rate = 0.4
        admin_post(
            client,
            base,
            args.admin_token,
            "/internal/mock",
            {"target": "mock", "fail_rate": fail_rate, "force_fail": False, "fail_status": 503},
        )
        admin_post(client, base, args.admin_token, "/internal/providers", {"disabled": ["mock_backup"]})
        no_fallback = sequential(client, f"{base}/v1/chat/completions", headers, payload, 200)
        admin_post(client, base, args.admin_token, "/internal/providers", {"disabled": []})
        with_fallback = sequential(client, f"{base}/v1/chat/completions", headers, payload, 200)
        admin_post(
            client,
            base,
            args.admin_token,
            "/internal/mock",
            {"target": "mock", "fail_rate": 0, "force_fail": False},
        )
        out["fallback"] = {
            "label": "mock",
            "injected_fail_rate": fail_rate,
        "max_retries": int(os.environ.get("MAX_RETRIES", "2")),
        "note": "fail_rate is applied on each mock attempt. Gateway retries can hide some injected failures before fallback runs.",
            "without_fallback": {
                "requests": len(no_fallback),
                "successes": sum(1 for r in no_fallback if r["status_code"] == 200),
                "success_rate": sum(1 for r in no_fallback if r["status_code"] == 200) / len(no_fallback),
            },
            "with_fallback": {
                "requests": len(with_fallback),
                "successes": sum(1 for r in with_fallback if r["status_code"] == 200),
                "success_rate": sum(1 for r in with_fallback if r["status_code"] == 200) / len(with_fallback),
                "failovers": sum(1 for r in with_fallback if r.get("failover") == "1"),
            },
        }

        # Rate limit accuracy: create a dedicated team with rpm 8
        team_key = f"bench_{int(time.time())}"
        admin_post(
            client,
            base,
            args.admin_token,
            "/internal/teams",
            {
                "name": f"bench-limit-{int(time.time())}",
                "api_key": team_key,
                "daily_token_budget": 100000,
                "rate_limit_rpm": 8,
            },
        )
        limit_headers = {"Authorization": f"Bearer {team_key}"}
        burst = parallel(f"{base}/v1/chat/completions", limit_headers, payload, 30, 30)
        out["rate_limit"] = {
            "label": "mock",
            "configured_rpm": 8,
            "burst_size": 30,
            "passed": sum(1 for r in burst if r["status_code"] == 200),
            "limited": sum(1 for r in burst if r["status_code"] == 429),
            "other": sum(1 for r in burst if r["status_code"] not in (200, 429)),
            "status_counts": {
                str(code): sum(1 for r in burst if r["status_code"] == code)
                for code in sorted({r["status_code"] for r in burst})
            },
        }

        # Recovery: disable primary, send traffic, re-enable, measure time until primary serves again
        admin_post(client, base, args.admin_token, "/internal/providers", {"disabled": ["mock"]})
        down_rows = sequential(client, f"{base}/v1/chat/completions", headers, payload, 8)
        t_enable = time.perf_counter()
        admin_post(client, base, args.admin_token, "/internal/providers", {"disabled": []})
        recovered_at = None
        recovery_rows = []
        for _ in range(40):
            row = post_chat(client, f"{base}/v1/chat/completions", headers, payload)
            recovery_rows.append(row)
            if row.get("provider") == "mock" and row.get("status_code") == 200:
                recovered_at = time.perf_counter()
                break
            time.sleep(0.05)
        out["recovery"] = {
            "label": "mock",
            "method": "Disable mock primary, confirm backup answers, re-enable primary, poll until primary serves again.",
            "during_outage_providers": [r.get("provider") for r in down_rows],
            "during_outage_successes": sum(1 for r in down_rows if r["status_code"] == 200),
            "recover_s": None if recovered_at is None else recovered_at - t_enable,
            "polls": len(recovery_rows),
        }

    results_dir = ROOT / "results"
    results_dir.mkdir(parents=True, exist_ok=True)
    raw_path = results_dir / "benchmark.json"
    raw_path.write_text(json.dumps(out, indent=2), encoding="utf-8")

    summary = {
        "collected_at": out["collected_at"],
        "provider": "mock",
        "machine": out["machine"],
        "gateway_overhead_added_p50_ms": (out["gateway_overhead"]["added_delay_ms"] or {}).get("p50_ms"),
        "gateway_overhead_added_p95_ms": (out["gateway_overhead"]["added_delay_ms"] or {}).get("p95_ms"),
        "direct_p50_ms": out["gateway_overhead"]["direct_mock"]["p50_ms"],
        "direct_p95_ms": out["gateway_overhead"]["direct_mock"]["p95_ms"],
        "relay_p50_ms": out["gateway_overhead"]["through_relay"]["p50_ms"],
        "relay_p95_ms": out["gateway_overhead"]["through_relay"]["p95_ms"],
        "throughput_ramp": out["throughput"]["ramp"],
        "success_rate_without_fallback": out["fallback"]["without_fallback"]["success_rate"],
        "success_rate_with_fallback": out["fallback"]["with_fallback"]["success_rate"],
        "rate_limit_passed": out["rate_limit"]["passed"],
        "rate_limit_configured": out["rate_limit"]["configured_rpm"],
        "recover_s": out["recovery"]["recover_s"],
    }
    (results_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
