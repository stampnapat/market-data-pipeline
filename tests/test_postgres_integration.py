"""Integration tests: the raw -> staging loader against a real Postgres warehouse.

Skipped unless WAREHOUSE_DB / LOADER_USER / LOADER_PASSWORD point at a reachable
warehouse (CI's dbt job, or `set -a; source .env; set +a` locally). They only touch
their own table, staging._itest_prices, which is dropped before and after each test.
"""

from __future__ import annotations

import os
from datetime import date
from decimal import Decimal

import pyarrow as pa
import pytest

from ingestion.datasets import PRICE, DatasetSpec
from ingestion.settings import WarehouseSettings
from ingestion.storage.delta import read_raw, write_raw

pytestmark = pytest.mark.integration

TABLE = "staging._itest_prices"
SPEC = DatasetSpec(
    key_fields=("symbol", "price_date"),
    partition_field="price_date",
    arrow_schema=pa.schema(
        [("symbol", pa.string()), ("price_date", pa.date32()), ("close", PRICE)]
    ),
    staging_table=TABLE,
    staging_ddl=f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    symbol        text           NOT NULL,
    price_date    date           NOT NULL,
    close         numeric(28, 8) NOT NULL,
    _ingested_at  timestamptz    NOT NULL,
    _source_file  text           NOT NULL,
    _loaded_at    timestamptz    NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, price_date)
);
""",
    check=lambda record, now: None,
)
DAY = date(2026, 11, 2)


@pytest.fixture
def conn():
    if not all(os.environ.get(v) for v in ("WAREHOUSE_DB", "LOADER_USER", "LOADER_PASSWORD")):
        pytest.skip("no warehouse configured (load .env to run integration tests)")
    import psycopg2

    from ingestion.storage.postgres import connect

    try:
        connection = connect(WarehouseSettings.from_env())
    except psycopg2.OperationalError as exc:
        if os.environ.get("CI"):  # CI configured a warehouse: unreachable is a failure
            raise
        pytest.skip(f"warehouse not reachable: {exc}")
    with connection, connection.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    yield connection
    with connection, connection.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    connection.close()


def load_day(conn, tmp_path, closes: dict[str, str], day: date = DAY) -> int:
    """Write a day to a local Delta raw table, read it back and load it into staging."""
    from ingestion.storage.postgres import load_table

    records = [{"symbol": s, "price_date": day, "close": Decimal(c)} for s, c in closes.items()]
    batch = write_raw(records, SPEC, "itest", str(tmp_path))
    return load_table(conn, read_raw(batch), batch, SPEC)


def rows(conn) -> dict[str, tuple[Decimal, object]]:
    with conn, conn.cursor() as cur:
        cur.execute(f"SELECT symbol, close, _loaded_at FROM {TABLE}")
        return {symbol: (close, loaded_at) for symbol, close, loaded_at in cur.fetchall()}


def test_reloading_the_same_day_creates_no_duplicates(conn, tmp_path):
    assert load_day(conn, tmp_path, {"AAA": "1.5", "BBB": "2.5"}) == 2
    assert load_day(conn, tmp_path, {"AAA": "1.5", "BBB": "2.5"}) == 2  # re-run
    assert {s: close for s, (close, _) in rows(conn).items()} == {
        "AAA": Decimal("1.5"),
        "BBB": Decimal("2.5"),
    }


def test_a_corrected_value_replaces_the_old_one(conn, tmp_path):
    load_day(conn, tmp_path, {"AAA": "1.5"})
    load_day(conn, tmp_path, {"AAA": "1.75"})  # source corrected the price
    assert rows(conn)["AAA"][0] == Decimal("1.75")


def test_reloading_unchanged_data_keeps_loaded_at(conn, tmp_path):
    """_loaded_at only moves when a value changes, so dbt skips unchanged re-runs."""
    load_day(conn, tmp_path, {"AAA": "1.5", "BBB": "2.5"})
    first = rows(conn)

    load_day(conn, tmp_path, {"AAA": "1.5", "BBB": "2.5"})  # identical re-run
    assert rows(conn) == first

    load_day(conn, tmp_path, {"AAA": "1.5", "BBB": "2.75"})  # only BBB changed
    after = rows(conn)
    assert after["AAA"] == first["AAA"]
    assert after["BBB"][0] == Decimal("2.75") and after["BBB"][1] > first["BBB"][1]


def test_an_empty_day_still_creates_the_staging_table(conn):
    from ingestion.storage.postgres import load_table

    assert load_table(conn, None, None, SPEC) == 0
    assert rows(conn) == {}


def test_source_file_records_the_delta_table_version(conn, tmp_path):
    load_day(conn, tmp_path, {"AAA": "1.5"})
    with conn, conn.cursor() as cur:
        cur.execute(f"SELECT _source_file FROM {TABLE}")
        assert cur.fetchone()[0].endswith("/delta/itest@v0")


HOURLY = "staging._itest_hourly"
HOURLY_SPEC = DatasetSpec(
    key_fields=("symbol", "observed_at"),
    partition_field="observed_at",
    arrow_schema=pa.schema(
        [("symbol", pa.string()), ("observed_at", pa.timestamp("ms", tz="UTC")), ("close", PRICE)]
    ),
    staging_table=HOURLY,
    staging_ddl=f"""
CREATE TABLE IF NOT EXISTS {HOURLY} (
    symbol        text           NOT NULL,
    observed_at   timestamptz    NOT NULL,
    close         numeric(28, 8) NOT NULL,
    _ingested_at  timestamptz    NOT NULL,
    _source_file  text           NOT NULL,
    _loaded_at    timestamptz    NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, observed_at)
);
""",
    check=lambda record, now: None,
)


def load_hours(conn, tmp_path, symbol: str, day: date, hours: list[int], spec=HOURLY_SPEC):
    from datetime import UTC, datetime

    from ingestion.storage.postgres import load_table

    records = [
        {
            "symbol": symbol,
            "observed_at": datetime(day.year, day.month, day.day, h, tzinfo=UTC),
            "close": Decimal(h + 1),
        }
        for h in hours
    ]
    batch = write_raw(records, spec, "itest_hourly", str(tmp_path))
    load_table(conn, read_raw(batch), batch, spec)


def hours_in_staging(conn) -> list[tuple[str, int, int]]:
    with conn, conn.cursor() as cur:
        cur.execute(
            "SELECT symbol, extract(day from observed_at at time zone 'UTC')::int,"
            " extract(hour from observed_at at time zone 'UTC')::int"
            f" FROM {HOURLY} ORDER BY 1, 2, 3"
        )
        return cur.fetchall()


@pytest.fixture
def hourly(conn):
    with conn, conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {HOURLY}")
    yield conn
    with conn, conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {HOURLY}")


def test_a_row_the_rerun_no_longer_delivers_leaves_staging(hourly, tmp_path):
    """Staging mirrors raw: a re-run that drops a row from its partition drops it here too."""
    load_hours(hourly, tmp_path, "AAA", DAY, [0, 1, 2])
    load_hours(hourly, tmp_path, "AAA", date(2026, 11, 3), [0, 1])  # another day
    load_hours(hourly, tmp_path, "BBB", DAY, [0])  # another symbol, same day
    load_hours(hourly, tmp_path, "AAA", DAY, [0, 2])  # re-run: hour 1 now quarantined
    assert hours_in_staging(hourly) == [
        ("AAA", 2, 0),
        ("AAA", 2, 2),
        ("AAA", 3, 0),
        ("AAA", 3, 1),
        ("BBB", 2, 0),
    ]


def test_a_latest_only_dataset_keeps_rows_a_later_run_does_not_repeat(hourly, tmp_path):
    """Thai gold: a later run of the day brings only the newest announcement."""
    from dataclasses import replace

    latest_only = replace(HOURLY_SPEC, latest_only=True)
    load_hours(hourly, tmp_path, "AAA", DAY, [2], spec=latest_only)
    load_hours(hourly, tmp_path, "AAA", DAY, [9], spec=latest_only)
    assert hours_in_staging(hourly) == [("AAA", 2, 2), ("AAA", 2, 9)]
