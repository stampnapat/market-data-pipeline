"""Raw-layer tests use a local folder as the Delta table location, so no MinIO is needed."""

from __future__ import annotations

from datetime import date, timedelta

import pyarrow as pa
import pytest
from deltalake import DeltaTable

from ingestion.datasets import PRICE
from ingestion.sources.binance import CANDLE_SPEC
from ingestion.storage.delta import (
    RawBatch,
    delta_schema,
    quarantine_uri,
    read_raw,
    table_uri,
    write_quarantine,
    write_raw,
)

DAY = date(2026, 11, 1)
DATASET = "binance_klines"


def shifted(records: list[dict], days: int, symbol: str | None = None) -> list[dict]:
    """The same candles moved by `days` (and optionally renamed), as another partition."""
    return [
        {
            **r,
            "symbol": symbol or r["symbol"],
            "open_time": r["open_time"] + timedelta(days=days),
            "close_time": r["close_time"] + timedelta(days=days),
        }
        for r in records
    ]


def rows_by_partition(uri: str) -> dict[tuple[str, str], int]:
    table = DeltaTable(uri).to_pyarrow_table(engine="datafusion")
    counts: dict[tuple[str, str], int] = {}
    for symbol, day in zip(table["symbol"].to_pylist(), table["date"].to_pylist(), strict=True):
        counts[(symbol, day.isoformat())] = counts.get((symbol, day.isoformat()), 0) + 1
    return counts


def test_table_locations():
    assert table_uri("s3://raw", DATASET) == "s3://raw/delta/binance_klines"
    assert quarantine_uri("s3://raw/", DATASET) == "s3://raw/delta/_quarantine/binance_klines"


def test_write_raw_creates_a_typed_table_partitioned_by_symbol_and_date(candles, tmp_path):
    batch = write_raw(candles, CANDLE_SPEC, DATASET, str(tmp_path))

    assert batch == RawBatch(table_uri(str(tmp_path), DATASET), 0, [("BTCUSDT", "2026-11-01")])
    dt = DeltaTable(batch.uri)
    assert dt.metadata().partition_columns == ["symbol", "date"]
    table = dt.to_pyarrow_table(engine="datafusion")
    assert table.num_rows == len(candles)
    schema = pa.schema(table.schema)
    assert schema.names == delta_schema(CANDLE_SPEC).names
    assert schema.field("close").type == PRICE  # money stays an exact decimal
    assert schema.field("date").type == pa.date32()
    assert schema.field("open_time").type == pa.timestamp("us", tz="UTC")  # Delta stores us


def test_rewriting_a_day_replaces_it_instead_of_appending(candles, tmp_path):
    write_raw(candles, CANDLE_SPEC, DATASET, str(tmp_path))
    batch = write_raw(candles, CANDLE_SPEC, DATASET, str(tmp_path))

    assert batch.version == 1
    assert rows_by_partition(batch.uri) == {("BTCUSDT", "2026-11-01"): len(candles)}


def test_rewriting_a_day_leaves_other_partitions_alone(candles, tmp_path):
    write_raw(
        candles + shifted(candles, 1) + shifted(candles, 0, "ETHUSDT"),
        CANDLE_SPEC,
        DATASET,
        str(tmp_path),
    )
    batch = write_raw(candles[:1], CANDLE_SPEC, DATASET, str(tmp_path))  # re-run BTC day 1

    assert rows_by_partition(batch.uri) == {
        ("BTCUSDT", "2026-11-01"): 1,
        ("BTCUSDT", "2026-11-02"): len(candles),
        ("ETHUSDT", "2026-11-01"): len(candles),
    }


def test_one_run_writes_all_its_partitions_in_one_commit(candles, tmp_path):
    """The reason for Delta: no state where one symbol is rewritten and another isn't."""
    batch = write_raw(candles + shifted(candles, 0, "ETHUSDT"), CANDLE_SPEC, DATASET, str(tmp_path))

    assert batch.partitions == [("BTCUSDT", "2026-11-01"), ("ETHUSDT", "2026-11-01")]
    assert len(list(DeltaTable(batch.uri).history())) == 1


def test_nothing_is_written_for_an_empty_batch(tmp_path):
    assert write_raw([], CANDLE_SPEC, DATASET, str(tmp_path)) is None
    assert not any(tmp_path.iterdir())


def test_read_raw_returns_the_batch_partitions_at_its_version(candles, tmp_path):
    first = write_raw(candles, CANDLE_SPEC, DATASET, str(tmp_path))
    write_raw(shifted(candles, 1), CANDLE_SPEC, DATASET, str(tmp_path))  # another day
    write_raw(candles[:1], CANDLE_SPEC, DATASET, str(tmp_path))  # day 1 rewritten later

    table = read_raw(first)
    assert table.num_rows == len(candles)  # the version it recorded, not the later rewrite
    assert set(table["date"].to_pylist()) == {DAY}


def test_batch_round_trips_through_xcom(candles, tmp_path):
    batch = write_raw(candles, CANDLE_SPEC, DATASET, str(tmp_path))
    assert RawBatch.from_xcom(batch.to_xcom()) == batch
    assert batch.source == f"{batch.uri}@v0"


def test_read_raw_refuses_an_empty_batch(tmp_path):
    with pytest.raises(ValueError):
        read_raw(RawBatch(str(tmp_path), 0, []))


def test_quarantine_day_is_replaced_and_cleared_by_a_clean_rerun(candles, tmp_path):
    rejects = [{**candles[0], "_reject_reason": "inconsistent_ohlc"}]
    other_day = [{**candles[1], "_reject_reason": "non_positive_price"}]
    base = str(tmp_path)

    assert write_quarantine(rejects, CANDLE_SPEC, DATASET, DAY, base) == 1
    assert write_quarantine(rejects, CANDLE_SPEC, DATASET, DAY, base) == 1  # replaced
    write_quarantine(other_day, CANDLE_SPEC, DATASET, DAY + timedelta(days=1), base)
    uri = quarantine_uri(base, DATASET)
    assert DeltaTable(uri).to_pyarrow_table(engine="datafusion").num_rows == 2

    assert write_quarantine([], CANDLE_SPEC, DATASET, DAY, base) == 0  # day 1 now clean
    remaining = DeltaTable(uri).to_pyarrow_table(engine="datafusion")
    assert remaining["_reject_reason"].to_pylist() == ["non_positive_price"]


def test_clean_run_without_a_quarantine_table_writes_nothing(tmp_path):
    assert write_quarantine([], CANDLE_SPEC, DATASET, DAY, str(tmp_path)) == 0
    assert not any(tmp_path.iterdir())


def test_read_raw_reads_only_the_batch_partitions_of_a_shared_version(candles, tmp_path):
    # one commit holds two days; a batch naming one of them must not get the other
    both = write_raw(candles + shifted(candles, 1), CANDLE_SPEC, DATASET, str(tmp_path))
    day_one = RawBatch(both.uri, both.version, [("BTCUSDT", DAY.isoformat())])
    assert set(read_raw(day_one)["date"].to_pylist()) == {DAY}


def test_a_run_records_its_own_commit_even_if_another_lands_right_after(
    candles, tmp_path, monkeypatch
):
    """Lineage must name this run's commit, not whatever version the table reached next."""
    import ingestion.storage.delta as delta

    real_write = delta.write_deltalake

    def write_then_someone_else_commits(uri, table, **kwargs):
        real_write(uri, table, **kwargs)
        monkeypatch.setattr(delta, "write_deltalake", real_write)  # only once
        real_write(
            uri,
            delta._to_table(shifted(candles, 5), CANDLE_SPEC, delta_schema(CANDLE_SPEC)),
            mode="append",
            partition_by=delta.PARTITION_COLUMNS,
        )

    write_raw(candles, CANDLE_SPEC, DATASET, str(tmp_path))  # v0
    monkeypatch.setattr(delta, "write_deltalake", write_then_someone_else_commits)
    batch = write_raw(shifted(candles, 1), CANDLE_SPEC, DATASET, str(tmp_path))  # v1, then v2

    assert batch.version == 1


def test_a_latest_only_dataset_keeps_earlier_announcements_of_the_day(tmp_path):
    from datetime import UTC, datetime

    from ingestion.sources.thai_gold import THAI_GOLD_SPEC

    def announcement(hour: int, price: str) -> dict:
        from decimal import Decimal

        return {
            "symbol": "TH_GOLD_BAR_965",
            "announced_at": datetime(2026, 11, 5, hour, tzinfo=UTC),
            "announcement_no": hour,
            "buy_price": Decimal(price),
            "sell_price": Decimal(price) + 100,
        }

    write_raw([announcement(2, "65000")], THAI_GOLD_SPEC, "thai_gold", str(tmp_path))
    batch = write_raw([announcement(9, "65250")], THAI_GOLD_SPEC, "thai_gold", str(tmp_path))
    hours = sorted(t.hour for t in read_raw(batch)["announced_at"].to_pylist())
    assert hours == [2, 9]  # a later run of the same day must not erase #1
