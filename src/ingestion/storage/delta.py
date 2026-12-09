"""Raw (bronze) layer as Delta Lake tables, written with delta-rs (no Spark needed).

One Delta table per dataset at <base>/delta/<dataset>, partitioned by symbol and date,
plus one quarantine table per dataset at <base>/delta/_quarantine/<dataset>.

Why Delta instead of plain Parquet files: a run writes all of its (symbol, date)
partitions in ONE commit. Plain files were rewritten one by one, so a run that failed
halfway left some symbols on the new data and others on the old. Delta also gives a
version history (time travel), which the staging load uses to read a fixed snapshot.

Generic over datasets: the DatasetSpec says which columns, types and date field to use.
Re-running a day replaces exactly that day's partitions, so writes stay idempotent.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from ingestion.datasets import UTC_MS, DatasetSpec, Record

log = logging.getLogger(__name__)

StorageOptions = dict[str, str] | None
PARTITION_COLUMNS = ["symbol", "date"]


def raw_schema(spec: DatasetSpec) -> pa.Schema:
    """Dataset columns + control column recording when the batch was written."""
    return spec.arrow_schema.append(pa.field("_ingested_at", UTC_MS))


def delta_schema(spec: DatasetSpec) -> pa.Schema:
    """Raw columns + the `date` partition column derived from spec.partition_field."""
    return raw_schema(spec).append(pa.field("date", pa.date32()))


def quarantine_schema(spec: DatasetSpec) -> pa.Schema:
    return delta_schema(spec).append(pa.field("_reject_reason", pa.string()))


def table_uri(base_uri: str, dataset: str) -> str:
    return f"{base_uri.rstrip('/')}/delta/{dataset}"


def quarantine_uri(base_uri: str, dataset: str) -> str:
    return f"{base_uri.rstrip('/')}/delta/_quarantine/{dataset}"


@dataclass(frozen=True)
class RawBatch:
    """What one ingestion run wrote: passed to the staging load through XCom."""

    uri: str
    version: int  # table version to read: at or after this run's commit
    partitions: list[tuple[str, str]]  # (symbol, ISO date) pairs this run replaced

    def to_xcom(self) -> dict[str, Any]:
        return {"uri": self.uri, "version": self.version, "partitions": self.partitions}

    @classmethod
    def from_xcom(cls, value: dict[str, Any]) -> RawBatch:
        return cls(value["uri"], value["version"], [tuple(p) for p in value["partitions"]])

    @property
    def source(self) -> str:
        """Lineage for staging's _source_file: which table and version a row came from."""
        return f"{self.uri}@v{self.version}"


def _as_date(value: date | datetime) -> date:
    return value.date() if isinstance(value, datetime) else value


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _partition_predicate(partitions: Iterable[tuple[str, str]]) -> str:
    """SQL predicate matching exactly these (symbol, date) partitions."""
    return " OR ".join(
        f"(symbol = {_quote(symbol)} AND date = {_quote(day)})" for symbol, day in partitions
    )


def _to_table(records: list[Record], spec: DatasetSpec, schema: pa.Schema) -> pa.Table:
    ingested_at = datetime.now(UTC)
    rows = [
        {**r, "_ingested_at": ingested_at, "date": _as_date(r[spec.partition_field])}
        for r in sorted(records, key=lambda r: tuple(r[f] for f in spec.key_fields))
    ]
    return pa.Table.from_pylist(rows, schema=schema)


def _table_partitions(table: pa.Table) -> list[tuple[str, str]]:
    pairs = zip(table.column("symbol").to_pylist(), table.column("date").to_pylist(), strict=True)
    return sorted({(symbol, day.isoformat()) for symbol, day in pairs})


def overwrite_partitions(
    table: pa.Table, uri: str, storage_options: StorageOptions = None
) -> RawBatch:
    """Replace the (symbol, date) partitions present in `table` in one atomic commit.

    Like Databricks' `replaceWhere`: other partitions are untouched, and re-writing the
    same partitions replaces them instead of appending duplicates.
    """
    partitions = _table_partitions(table)
    write_deltalake(
        uri,
        table,
        mode="overwrite",
        predicate=_partition_predicate(partitions),
        partition_by=PARTITION_COLUMNS,
        storage_options=storage_options,
    )
    version = DeltaTable(uri, storage_options=storage_options).version()
    log.info(
        "Replaced %d partitions (%d rows) in %s, now v%d",
        len(partitions),
        table.num_rows,
        uri,
        version,
    )
    return RawBatch(uri, version, partitions)


def write_raw(
    records: list[Record],
    spec: DatasetSpec,
    dataset: str,
    base_uri: str,
    storage_options: StorageOptions = None,
) -> RawBatch | None:
    """Write valid records into the dataset's Delta table. None when there is nothing to write."""
    if not records:
        log.info("No valid records for %s: nothing written", dataset)
        return None
    table = _to_table(records, spec, delta_schema(spec))
    return overwrite_partitions(table, table_uri(base_uri, dataset), storage_options)


def read_raw(batch: RawBatch, storage_options: StorageOptions = None) -> pa.Table:
    """Read the batch's partitions from the table version it recorded."""
    if not batch.partitions:
        raise ValueError("batch has no partitions to read")
    dt = DeltaTable(batch.uri, version=batch.version, storage_options=storage_options)
    return dt.to_pyarrow_table(filters=_partition_predicate(batch.partitions), engine="datafusion")


def write_quarantine(
    rejects: list[Record],
    spec: DatasetSpec,
    dataset: str,
    day: date,
    base_uri: str,
    storage_options: StorageOptions = None,
) -> int:
    """Replace this run's rejected rows (partition date=<day>). Returns the row count.

    A clean re-run deletes the day's old rejects, so quarantine always reflects the
    latest run, as the per-day reject files did before.
    """
    uri = quarantine_uri(base_uri, dataset)
    predicate = f"date = {_quote(day.isoformat())}"
    if not rejects:
        try:
            dt = DeltaTable(uri, storage_options=storage_options)
        except TableNotFoundError:
            return 0
        metrics = dt.delete(predicate)
        if metrics.get("num_deleted_rows"):
            log.info("Removed %d stale quarantined rows for %s", metrics["num_deleted_rows"], day)
        return 0

    ingested_at = datetime.now(UTC)
    table = pa.Table.from_pylist(
        [{**r, "_ingested_at": ingested_at, "date": day} for r in rejects],
        schema=quarantine_schema(spec),
    )
    write_deltalake(
        uri,
        table,
        mode="overwrite",
        predicate=predicate,
        partition_by=["date"],
        storage_options=storage_options,
    )
    log.warning("Quarantined %d rows to %s (date=%s)", table.num_rows, uri, day)
    return table.num_rows
