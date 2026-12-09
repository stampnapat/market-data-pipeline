from __future__ import annotations

from datetime import UTC, datetime

import pendulum
import pytest

from ingestion.windows import resolve_window

NOW = datetime(2026, 12, 9, 13, 16, tzinfo=UTC)


def test_scheduled_run_keeps_its_data_interval():
    start = pendulum.datetime(2026, 11, 17, tz="UTC")
    assert resolve_window(start, start.add(days=1), NOW) == (start, start.add(days=1))


def test_manual_run_without_interval_covers_previous_complete_utc_day():
    # Airflow 3 manual triggers have no logical date, so no data interval
    assert resolve_window(None, None, NOW) == (
        datetime(2026, 12, 8, tzinfo=UTC),
        datetime(2026, 12, 9, tzinfo=UTC),
    )


def test_previous_day_is_counted_in_utc_not_local_time():
    # 06:30 on Dec 9 in Bangkok is still Dec 8 in UTC
    bangkok_morning = pendulum.datetime(2026, 12, 9, 6, 30, tz="Asia/Bangkok")
    start, end = resolve_window(None, None, bangkok_morning)
    assert (start, end) == (datetime(2026, 12, 7, tzinfo=UTC), datetime(2026, 12, 8, tzinfo=UTC))


def test_half_defined_interval_fails_loudly():
    with pytest.raises(ValueError, match="Half-defined"):
        resolve_window(NOW, None, NOW)
