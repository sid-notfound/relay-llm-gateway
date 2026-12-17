"""Run the same hourly rollups as the Airflow DAG. Safe to rerun for one hour."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.db import connect_pool
from app.rollups import rollup_hour, rollup_range


def parse_hour(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


async def main_async(args: argparse.Namespace) -> int:
    get_settings.cache_clear()
    settings = get_settings()
    pool = await connect_pool(settings)
    try:
        if args.hour:
            reports = [await rollup_hour(pool, parse_hour(args.hour))]
        else:
            end = datetime.now(timezone.utc)
            start = end - timedelta(hours=args.hours)
            reports = await rollup_range(pool, start, end)
        print(json.dumps(reports, indent=2, default=str))
        return 0 if all(item["ok"] for item in reports) else 1
    finally:
        await pool.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--hour", help="UTC hour start, ISO-8601")
    parser.add_argument("--hours", type=int, default=2, help="Lookback hours when --hour is omitted")
    args = parser.parse_args()
    raise SystemExit(asyncio.run(main_async(args)))


if __name__ == "__main__":
    main()
