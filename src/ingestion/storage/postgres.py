"""Load raw rows (read from the Delta raw layer) into Postgres staging with an idempotent upsert.

Generic over datasets: table name, DDL, columns and key come from the DatasetSpec.
"""

from __future__ import annotations

import logging

import psycopg2
import pyarrow as pa
from psycopg2.extensions import connection as Connection
from psycopg2.extras import execute_values

from ingestion.datasets import DatasetSpec
from ingestion.settings import WarehouseSettings
from ingestion.storage.delta import RawBatch

log = logging.getLogger(__name__)


def staging_columns(spec: DatasetSpec) -> list[str]:
    """Dataset columns + control columns, in the order we insert them."""
    return [*spec.arrow_schema.names, "_ingested_at", "_source_file"]


def upsert_sql(spec: DatasetSpec) -> str:
    """Same key again -> update the row instead of inserting a duplicate (like Delta MERGE).

    The update only fires when a dataset value actually changed (like comparing a
    hash of the values before a MERGE). A re-run that delivers the same data leaves
    the row alone, so _loaded_at means "when this row last changed" and dbt's
    incremental models don't re-process unchanged days. _ingested_at / _source_file
    therefore point at the load that last changed the row.
    """
    columns = staging_columns(spec)
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c not in spec.key_fields)
    values = [c for c in spec.arrow_schema.names if c not in spec.key_fields]
    changed = (
        f" WHERE ({', '.join(f't.{c}' for c in values)})"
        f" IS DISTINCT FROM ({', '.join(f'EXCLUDED.{c}' for c in values)})"
        if values
        else ""
    )
    return (
        f"INSERT INTO {spec.staging_table} AS t ({', '.join(columns)}) VALUES %s "
        f"ON CONFLICT ({', '.join(spec.key_fields)}) DO UPDATE SET {updates}, _loaded_at = now()"
        f"{changed};"
    )


def connect(settings: WarehouseSettings) -> Connection:
    return psycopg2.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.dbname,
        user=settings.user,
        password=settings.password,
    )


def _partition_day(spec: DatasetSpec) -> str:
    """SQL for the raw `date` partition of a staging row (UTC day of the partition field)."""
    field = spec.partition_field
    if pa.types.is_timestamp(spec.arrow_schema.field(field).type):
        return f"(t.{field} at time zone 'UTC')::date"
    return f"t.{field}"


def delete_missing_sql(spec: DatasetSpec) -> str:
    """Delete staging rows in the batch's partitions whose key the batch no longer has."""
    keys = ", ".join(f"t.{k}" for k in spec.key_fields)
    return (
        f"DELETE FROM {spec.staging_table} AS t"
        f" WHERE (t.symbol, {_partition_day(spec)}) IN %(partitions)s"
        f" AND ({keys}) NOT IN %(keys)s;"
    )


def load_table(
    conn: Connection, table: pa.Table | None, batch: RawBatch | None, spec: DatasetSpec
) -> int:
    """Make staging match the batch's raw partitions, in ONE transaction. Returns the rows.

    Rows are upserted; for a dataset that delivers whole partitions, rows of those
    partitions that the batch no longer has (now quarantined, or dropped by the source)
    are deleted, as the raw overwrite dropped them. `_source_file` records the Delta
    table and version read. Extra columns in `table`, such as `date`, are ignored. With
    no batch (an allowed empty day) it still creates the staging table if it is missing.
    """
    source = batch.source if batch else "empty batch"
    columns = staging_columns(spec)
    records = table.to_pylist() if table is not None else []
    rows = [tuple(r[c] for c in columns[:-1]) + (source,) for r in records]
    with conn, conn.cursor() as cur:  # `with conn` = commit on success, rollback on error
        cur.execute(spec.staging_ddl)
        if rows:
            execute_values(cur, upsert_sql(spec), rows)
        if batch and rows and not spec.latest_only:
            cur.execute(
                delete_missing_sql(spec),
                {
                    "partitions": tuple(tuple(p) for p in batch.partitions),
                    "keys": tuple(tuple(r[k] for k in spec.key_fields) for r in records),
                },
            )
            if cur.rowcount:
                log.warning("Deleted %d staging rows no longer in raw", cur.rowcount)
    log.info("Upserted %d rows from %s into %s", len(rows), source, spec.staging_table)
    return len(rows)
