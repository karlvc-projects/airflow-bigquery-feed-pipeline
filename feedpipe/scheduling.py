"""Pure scheduling helpers used by the DAG factory (kept Airflow-free so they unit-test fast)."""

from __future__ import annotations

from datetime import datetime, time, timedelta


def sensor_timeout_seconds(expected_by_utc: str, schedule_start: time = time(0, 0)) -> int:
    """How long the file sensor may wait before the feed counts as late.

    The DAG run starts at `schedule_start` (UTC). The sensor keeps poking until the
    feed's `expected_by_utc` deadline; after that it fails and the late-feed alert fires.
    A deadline earlier than the start time is treated as "next day".
    """
    hh, mm = (int(x) for x in expected_by_utc.split(":"))
    start = datetime.combine(datetime(2000, 1, 1), schedule_start)
    deadline = datetime.combine(datetime(2000, 1, 1), time(hh, mm))
    if deadline <= start:
        deadline += timedelta(days=1)
    return int((deadline - start).total_seconds())


def partition_decorator(table_id: str, ds: str) -> str:
    """Target a single daily partition: project.dataset.table$YYYYMMDD.

    Loading with WRITE_TRUNCATE into the partition makes reruns and backfills
    idempotent: re-running a day replaces that day, it never duplicates it.
    """
    return f"{table_id}${ds.replace('-', '')}"
