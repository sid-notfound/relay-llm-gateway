"""Replay Azure LLM inference token sizes against the mock provider through Relay."""

from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]


def dummy_prompt(token_count: int) -> str:
    n = max(1, min(token_count, 512))
    return " ".join(["tok"] * n)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--api-key", default="relay_demo_local_only")
    parser.add_argument("--trace", default=str(ROOT / "data" / "AzureLLMInferenceTrace_conv.csv"))
    parser.add_argument("--limit", type=int, default=40)
    parser.add_argument("--out", default=str(ROOT / "results" / "trace_replay.json"))
    args = parser.parse_args()

    rows = []
    with open(args.trace, newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for i, row in enumerate(reader):
            if i >= args.limit:
                break
            rows.append(row)

    headers = {"Authorization": f"Bearer {args.api_key}"}
    results = []
    started = time.perf_counter()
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
            response = client.post(f"{args.base_url}/v1/chat/completions", headers=headers, json=payload)
            results.append(
                {
                    "context_tokens": context_tokens,
                    "generated_tokens": generated,
                    "status_code": response.status_code,
                    "latency_ms": (time.perf_counter() - t0) * 1000,
                    "provider": response.headers.get("X-Relay-Provider"),
                    "request_id": response.headers.get("X-Request-Id"),
                }
            )

    ok = [r for r in results if r["status_code"] == 200]
    summary = {
        "source": "Azure LLM inference trace 2023, conversation split",
        "rows_replayed": len(results),
        "successes": len(ok),
        "errors": len(results) - len(ok),
        "wall_s": time.perf_counter() - started,
        "latencies_ms": [r["latency_ms"] for r in ok],
        "rows": results,
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ("rows_replayed", "successes", "errors", "wall_s")}, indent=2))


if __name__ == "__main__":
    main()
