"""Which time window an ingestion run covers."""

from __future__ import annotations

from datetime import UTC, datetime, time, timedelta


def resolve_window(
    start: datetime | None, end: datetime | None, now: datetime
) -> tuple[datetime, datetime]:
    """Return the run's half-open window [start, end).

    Scheduled and backfill runs bring their data interval. In Airflow 3 a manually
    triggered run has none (no logical date), so it covers the previous complete UTC
    day: the same day the next scheduled run would fetch.
    """
    if start is not None and end is not None:
        return start, end
    if start is not None or end is not None:
        raise ValueError(f"Half-defined data interval: start={start}, end={end}")
    today = datetime.combine(now.astimezone(UTC).date(), time(), tzinfo=UTC)
    return today - timedelta(days=1), today
