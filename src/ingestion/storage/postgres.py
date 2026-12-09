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


def load_table(conn: Connection, table: pa.Table | None, source: str, spec: DatasetSpec) -> int:
    """Upsert every row of `table` in ONE transaction. Returns the row count.

    `source` is stored in _source_file for lineage (the Delta table and version read).
    Extra columns in `table`, such as the `date` partition column, are ignored. With no
    table (an allowed empty day) it still creates the staging table if it is missing.
    """
    columns = staging_columns(spec)
    records = table.to_pylist() if table is not None else []
    rows = [tuple(r[c] for c in columns[:-1]) + (source,) for r in records]
    with conn, conn.cursor() as cur:  # `with conn` = commit on success, rollback on error
        cur.execute(spec.staging_ddl)
        if rows:
            execute_values(cur, upsert_sql(spec), rows)
    log.info("Upserted %d rows from %s into %s", len(rows), source, spec.staging_table)
    return len(rows)
