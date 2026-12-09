"""One-off: copy the old plain-Parquet raw layer into the Delta tables.

Before the Delta raw layer, raw data lived in MinIO as one Parquet file per partition:
  raw/<dataset>/symbol=<X>/date=<D>/data.parquet
  raw/_quarantine/<dataset>/date=<D>/rejects.parquet
This copies every such file into raw/delta/<dataset> and raw/delta/_quarantine/<dataset>.
Most sources can be re-fetched with a backfill, but Thai gold is latest-only: its old
files are the only raw copy of past days.

Idempotent: each partition is replaced, so running it twice gives the same tables. The
old files are left in place; delete them yourself once the Delta tables look right.

    set -a; source .env; set +a
    python scripts/migrate_raw_to_delta.py            # dry run: list what would be copied
    python scripts/migrate_raw_to_delta.py --apply
"""

from __future__ import annotations

import argparse
import os
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import write_deltalake
from pyarrow import fs

from ingestion.settings import MinioSettings
from ingestion.sources.registry import load_sources
from ingestion.storage.delta import (
    delta_schema,
    overwrite_partitions,
    quarantine_schema,
    quarantine_uri,
    table_uri,
)

CONFIG = Path(os.environ.get("PIPELINE_CONFIG", Path(__file__).parents[1] / "config/sources.yml"))


def make_filesystem(settings: MinioSettings) -> fs.S3FileSystem:
    return fs.S3FileSystem(
        access_key=settings.access_key,
        secret_key=settings.secret_key,
        endpoint_override=settings.endpoint,
        scheme="http",
        region="us-east-1",
    )


def find_files(filesystem: fs.FileSystem, prefix: str, name: str) -> list[str]:
    info = filesystem.get_file_info(fs.FileSelector(prefix, recursive=True, allow_not_found=True))
    return sorted(i.path for i in info if i.type == fs.FileType.File and i.base_name == name)


def partition_value(path: str, key: str) -> str:
    return next(part.split("=", 1)[1] for part in path.split("/") if part.startswith(f"{key}="))


def with_date(table: pa.Table, day: date, schema: pa.Schema) -> pa.Table:
    table = table.append_column("date", pa.array([day] * table.num_rows, pa.date32()))
    return table.select(schema.names).cast(schema)


def migrate(dataset: str, spec, filesystem, settings, apply: bool) -> None:
    options = settings.delta_storage_options()
    raw_files = find_files(filesystem, f"{settings.bucket}/{dataset}", "data.parquet")
    rejects = find_files(filesystem, f"{settings.bucket}/_quarantine/{dataset}", "rejects.parquet")
    print(f"{dataset}: {len(raw_files)} raw files, {len(rejects)} quarantine files")
    if not apply:
        return

    if raw_files:
        tables = [
            with_date(
                pq.read_table(p, filesystem=filesystem),
                date.fromisoformat(partition_value(p, "date")),
                delta_schema(spec),
            )
            for p in raw_files
        ]
        batch = overwrite_partitions(
            pa.concat_tables(tables), table_uri(settings.base_uri, dataset), options
        )
        print(f"  -> {batch.uri} v{batch.version}: {len(batch.partitions)} partitions")

    for path in rejects:
        day = partition_value(path, "date")
        table = with_date(
            pq.read_table(path, filesystem=filesystem),
            date.fromisoformat(day),
            quarantine_schema(spec),
        )
        write_deltalake(
            quarantine_uri(settings.base_uri, dataset),
            table,
            mode="overwrite",
            predicate=f"date = '{day}'",
            partition_by=["date"],
            storage_options=options,
        )
    if rejects:
        print(f"  -> {quarantine_uri(settings.base_uri, dataset)}: {len(rejects)} days")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--apply", action="store_true", help="write (default: dry run)")
    args = parser.parse_args()

    settings = MinioSettings.from_env()
    filesystem = make_filesystem(settings)
    for dataset, source in load_sources(CONFIG).items():
        migrate(dataset, source.spec, filesystem, settings, args.apply)
    if not args.apply:
        print("dry run: nothing written (pass --apply)")


if __name__ == "__main__":
    main()
