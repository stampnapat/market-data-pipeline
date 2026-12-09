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
from pyarrow import fs

from ingestion.datasets import PRICE, DatasetSpec
from ingestion.settings import WarehouseSettings
from ingestion.storage.minio import write_raw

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
        pytest.skip(f"warehouse not reachable: {exc}")
    with connection, connection.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    yield connection
    with connection, connection.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    connection.close()


def write_day(tmp_path, closes: dict[str, str]) -> tuple[fs.FileSystem, list[str]]:
    """Write one raw Parquet file per symbol for DAY into a local 'bucket'."""
    local = fs.LocalFileSystem()
    records = [{"symbol": s, "price_date": DAY, "close": Decimal(c)} for s, c in closes.items()]
    return local, write_raw(records, SPEC, "itest", local, str(tmp_path))


def rows(conn) -> dict[str, tuple[Decimal, object]]:
    with conn, conn.cursor() as cur:
        cur.execute(f"SELECT symbol, close, _loaded_at FROM {TABLE}")
        return {symbol: (close, loaded_at) for symbol, close, loaded_at in cur.fetchall()}


def test_reloading_the_same_day_creates_no_duplicates(conn, tmp_path):
    from ingestion.storage.postgres import load_files

    local, paths = write_day(tmp_path, {"AAA": "1.5", "BBB": "2.5"})
    assert load_files(conn, local, paths, SPEC) == 2
    assert load_files(conn, local, paths, SPEC) == 2  # re-run of the same day
    assert {s: close for s, (close, _) in rows(conn).items()} == {
        "AAA": Decimal("1.5"),
        "BBB": Decimal("2.5"),
    }


def test_a_corrected_value_replaces_the_old_one(conn, tmp_path):
    from ingestion.storage.postgres import load_files

    local, paths = write_day(tmp_path, {"AAA": "1.5"})
    load_files(conn, local, paths, SPEC)
    local, paths = write_day(tmp_path, {"AAA": "1.75"})  # source corrected the price
    load_files(conn, local, paths, SPEC)
    assert rows(conn)["AAA"][0] == Decimal("1.75")


def test_reloading_unchanged_data_keeps_loaded_at(conn, tmp_path):
    """_loaded_at only moves when a value changes, so dbt skips unchanged re-runs."""
    from ingestion.storage.postgres import load_files

    local, paths = write_day(tmp_path, {"AAA": "1.5", "BBB": "2.5"})
    load_files(conn, local, paths, SPEC)
    first = rows(conn)

    load_files(conn, local, paths, SPEC)  # identical re-run
    assert rows(conn) == first

    local, paths = write_day(tmp_path, {"AAA": "1.5", "BBB": "2.75"})  # only BBB changed
    load_files(conn, local, paths, SPEC)
    after = rows(conn)
    assert after["AAA"] == first["AAA"]
    assert after["BBB"][0] == Decimal("2.75") and after["BBB"][1] > first["BBB"][1]
