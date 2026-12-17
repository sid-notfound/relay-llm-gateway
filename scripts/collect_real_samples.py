"""Send a small Dolly prompt sample to real providers through Relay.

Uses few requests because OpenRouter free models allow 50 requests/day without credits.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]


def load_prompts(path: Path, limit: int) -> list[str]:
    prompts = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            row = json.loads(line)
            text = (row.get("instruction") or "").strip()
            if text:
                prompts.append(text)
            if len(prompts) >= limit:
                break
    return prompts


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--api-key", default=os.environ.get("RELAY_DEMO_API_KEY", "relay_demo_local_only"))
    parser.add_argument("--dolly", default=str(ROOT / "data" / "databricks-dolly-15k.jsonl"))
    parser.add_argument("--limit", type=int, default=4)
    parser.add_argument("--out", default=str(ROOT / "results" / "real_provider_samples.json"))
    args = parser.parse_args()

    prompts = load_prompts(Path(args.dolly), args.limit)
    headers = {"Authorization": f"Bearer {args.api_key}"}
    rows = []
    with httpx.Client(timeout=60.0) as client:
        health = client.get(f"{args.base_url}/health").json()
        for prompt in prompts:
            payload = {
                "model": "relay-real",
                "messages": [{"role": "user", "content": prompt[:500]}],
                "max_tokens": 64,
            }
            t0 = time.perf_counter()
            response = client.post(f"{args.base_url}/v1/chat/completions", headers=headers, json=payload)
            rows.append(
                {
                    "prompt": prompt[:200],
                    "status_code": response.status_code,
                    "latency_ms": (time.perf_counter() - t0) * 1000,
                    "provider": response.headers.get("X-Relay-Provider"),
                    "failover": response.headers.get("X-Relay-Failover"),
                    "request_id": response.headers.get("X-Request-Id"),
                    "error": None if response.status_code == 200 else response.text[:300],
                }
            )

    by_provider: dict[str, list] = {}
    for row in rows:
        by_provider.setdefault(row.get("provider") or "none", []).append(row)

    summary = {
        "collected_at": datetime.now(timezone.utc).isoformat(),
        "health": health,
        "sample_size": len(rows),
        "note": "Small Dolly sample. OpenRouter free models are limited to 50 requests/day without purchased credits.",
        "rows": rows,
        "by_provider": {
            name: {
                "requests": len(items),
                "successes": sum(1 for i in items if i["status_code"] == 200),
                "errors": sum(1 for i in items if i["status_code"] != 200),
                "latencies_ms": [i["latency_ms"] for i in items if i["status_code"] == 200],
            }
            for name, items in by_provider.items()
        },
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary["by_provider"], indent=2))


if __name__ == "__main__":
    main()
