"""Hourly Relay usage and provider-health tables.

Airflow 3.4.1: a bare cron string uses CronTriggerTimetable with a zero-width
interval. Hourly rollups need CronDataIntervalTimetable so each run covers one
closed hour. Tasks upsert that hour from request_logs, then fail if quality
checks do not match. Reruns and backfills overwrite the same hour.
"""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone

from airflow.sdk import CronDataIntervalTimetable, dag, get_current_context, task


async def _run_hour() -> dict:
    from app.db import connect_pool
    from app.config import get_settings
    from app.rollups import rollup_hour

    get_settings.cache_clear()
    settings = get_settings()
    pool = await connect_pool(settings)
    try:
        context = get_current_context()
        start = context["data_interval_start"]
        if start.tzinfo is None:
            start = start.replace(tzinfo=timezone.utc)
        report = await rollup_hour(pool, start)
        if not report["ok"]:
            raise ValueError(f"hourly data quality failed: {report}")
        return report
    finally:
        await pool.close()


@dag(
    dag_id="relay_hourly_rollups",
    schedule=CronDataIntervalTimetable("@hourly", timezone="UTC"),
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["relay"],
    doc_md=__doc__,
)
def relay_hourly_rollups():
    @task
    def build_hourly_tables() -> dict:
        os.environ.setdefault("DATABASE_URL", os.environ.get("RELAY_DATABASE_URL", ""))
        return asyncio.run(_run_hour())

    @task
    def data_quality(report: dict) -> dict:
        if not report.get("ok"):
            raise ValueError(f"hourly data quality failed: {report}")
        return report

    data_quality(build_hourly_tables())


relay_hourly_rollups()
