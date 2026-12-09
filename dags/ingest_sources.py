"""One daily ingestion DAG per entry in config/sources.yml (DAG factory).

Each DAG: API -> validate -> MinIO raw (Parquet) -> Postgres staging, for exactly one
UTC day (its data interval). Re-running a day overwrites the same raw files and
upserts the same rows, so it is idempotent. Adding a source to the YAML adds a DAG.
A successful staging load emits the asset `ingested.<source>`, which schedules dbt.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from pipeline_assets import CONFIG_PATH, ingested_asset, source_entries


def build_ingestion_dag(source_name: str, source_type: str) -> None:
    @dag(
        dag_id=source_name,
        # Interval timetable: the run for day D starts after D has ended, with
        # data_interval_start = D 00:00 UTC and data_interval_end = D+1 00:00 UTC.
        schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
        start_date=datetime(2026, 8, 1, tzinfo=UTC),
        catchup=False,  # history is loaded explicitly with `airflow backfill create`
        max_active_runs=4,
        default_args={
            "retries": 3,
            "retry_delay": timedelta(minutes=1),
            "retry_exponential_backoff": True,
            "execution_timeout": timedelta(minutes=10),
        },
        tags=["ingestion", source_type],
    )
    def ingestion():
        @task
        def ingest_to_raw(**context) -> dict | None:
            """Fetch one day, validate it, write it (+ quarantine) to the Delta raw layer."""
            # Imports live inside tasks so the dag-processor can parse this file quickly
            from ingestion.settings import MinioSettings
            from ingestion.sources.registry import load_sources
            from ingestion.storage.delta import write_quarantine, write_raw
            from ingestion.validation import validate_records
            from ingestion.windows import resolve_window

            # Manual runs have no data interval in Airflow 3: resolve_window falls back
            # to the previous complete UTC day
            start, end = resolve_window(
                context.get("data_interval_start"),
                context.get("data_interval_end"),
                now=datetime.now(UTC),
            )
            source = load_sources(CONFIG_PATH)[source_name]
            records = source.fetch(start, end)
            result = validate_records(records, source.spec, now=datetime.now(UTC))

            settings = MinioSettings.from_env()
            options = settings.delta_storage_options()
            batch = write_raw(result.valid, source.spec, source_name, settings.base_uri, options)
            write_quarantine(
                result.quarantined,
                source.spec,
                source_name,
                start.date(),
                settings.base_uri,
                options,
            )
            # Small dict (table URI, version, partitions) -> fine to pass via XCom
            return batch.to_xcom() if batch else None

        # On success, mark "ingested.<source>" as updated -> triggers the dbt DAG
        @task(outlets=[ingested_asset(source_name)])
        def load_to_staging(batch: dict | None) -> int:
            """Upsert the run's raw partitions into the source's staging table."""
            from ingestion.settings import MinioSettings, WarehouseSettings
            from ingestion.sources.registry import load_sources
            from ingestion.storage.delta import RawBatch, read_raw
            from ingestion.storage.postgres import connect, load_table

            spec = load_sources(CONFIG_PATH)[source_name].spec
            table, source = None, "empty batch"  # a day the spec allows to be empty
            if batch is not None:
                raw = RawBatch.from_xcom(batch)
                # Reads the version ingest_to_raw recorded, so a retry loads the same rows
                table = read_raw(raw, MinioSettings.from_env().delta_storage_options())
                source = raw.source
            conn = connect(WarehouseSettings.from_env())
            try:
                return load_table(conn, table, source, spec)
            finally:
                conn.close()

        load_to_staging(ingest_to_raw())

    ingestion()


for entry in source_entries():
    build_ingestion_dag(entry["name"], entry["type"])
