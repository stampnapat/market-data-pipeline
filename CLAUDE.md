# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A local batch pipeline: daily ingestion from four APIs (Binance klines, Twelve Data XAU/USD, Frankfurter USD/THB, a Thai gold JSON mirror) goes to Delta Lake tables in MinIO (written with delta-rs, no Spark), is upserted into Postgres `staging`, then dbt models it into `intermediate` and `marts`, which Metabase reads. Airflow 3 (LocalExecutor) orchestrates all of it, and everything runs through `docker compose up -d`. README.md has the full design rationale and the data quality matrix.

## Commands

Local dev (Python 3.12, uv). dbt and the ingestion code read connection settings from env vars, so source `.env` first:

```bash
uv venv --python 3.12 .venv && source .venv/bin/activate
uv pip install -e ".[dev,dbt]"
set -a; source .env; set +a

pytest                                   # unit tests: no network, MinIO or Postgres
pytest tests/test_frankfurter.py::test_name   # single test
pytest -m integration                    # Postgres integration tests (need .env + running Postgres)
ruff check . && ruff format --check .    # CI runs both; line length 100
cd dbt && dbt build --profiles-dir .     # needs local Postgres from docker compose
dbt build --profiles-dir . --select fact_price+   # one model and its downstream
dbt test --profiles-dir . --select test_type:unit  # dbt unit tests (mart gap rules)
```

Stack and backfills:

```bash
docker compose up -d && docker compose ps
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id binance_klines --from-date 2026-08-07 --to-date 2026-11-04
# a missed or failed day (catchup=False never fills it by itself):
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id binance_klines --from-date 2026-12-10 --to-date 2026-12-11 --reprocess-behavior failed
docker compose exec airflow-scheduler airflow dags list-import-errors
```

`./dags`, `./src` and `./dbt` are mounted into the Airflow containers, so the running stack executes whatever branch is checked out.

CI (`.github/workflows/ci.yml`) has three jobs: ruff + pytest; DAG parsing (`tests/test_dags.py` under Airflow 3.3.2 installed with the image's constraints; skipped locally without Airflow); and, on a fresh Postgres, `infra/postgres/init.sh`, `scripts/create_staging_tables.py` (empty staging tables from each DatasetSpec's DDL), the integration tests, then `dbt build`. CI's dbt data tests therefore run against empty tables; the dbt unit tests are what exercise the mart logic there.

## Architecture

**Config-driven ingestion.** `config/sources.yml` lists the datasets. Each entry has a `type`, which `src/ingestion/sources/registry.py` (`SOURCE_TYPES`) maps to a `Source` subclass. A source class sets `type_name` and a class-level `spec: DatasetSpec` (`src/ingestion/datasets.py`), and implements `fetch(start, end)` for the half-open UTC window `[start, end)`. The `DatasetSpec` holds everything that varies per dataset: natural key, partition field, Arrow schema, staging table and DDL, row-check function, and `allow_empty`. Validation (`validation.py`), the Delta raw writer (`storage/delta.py`) and the Postgres upsert loader (`storage/postgres.py`) are generic and read only the spec.

Adding a source means four things: write the Source class with its spec (put the row check in `validation.py`), register it in `SOURCE_TYPES`, add a YAML entry, and add the dbt side (source in `dbt/models/staging/_sources.yml`, a `stg_` view, a branch in `fact_price`, and a row in `dbt/seeds/asset_reference.csv`). No DAG code changes.

**DAGs.** `dags/ingest_sources.py` is a DAG factory that builds one DAG per YAML entry, with `dag_id` = source name. Each DAG has two tasks: `ingest_to_raw` (fetch → validate → write the raw Delta table and quarantine, returning a `RawBatch` of table URI, version and partitions via XCom) and `load_to_staging` (read that version's partitions, upsert in a single transaction). The second task emits the Airflow Asset `ingested.<source>`. `dags/dbt_transform.py` is scheduled on the OR of all those assets and runs `dbt build`. `dags/data_checks.py` runs daily on a clock (`dbt source freshness` and the missing-crypto-day test as an error); on assets alone it couldn't notice a pipeline that stopped delivering. Inside `dbt build` that test is only a warning: the marts are gap-aware, and as an error it froze every analytics mart for a week. Shared Asset helpers live in `dags/pipeline_assets.py`. Keep heavy imports inside task functions so DAG parsing stays fast.

**Timetable semantics.** Ingestion uses `CronDataIntervalTimetable("0 0 * * *")`. The run for day D fetches exactly D 00:00 to D+1 00:00 UTC and starts only after D ends. `catchup=False`, so history is loaded with `airflow backfill create`. Airflow passes `pendulum` datetimes, and a regression test covers this (`pendulum` is a dev dependency).

**Idempotency is a core invariant. Preserve it in every change:**
- Raw: one Delta table per dataset at `raw/delta/<dataset>`, partitioned by `(symbol, date)`. A run replaces exactly its partitions with one predicate overwrite (atomic, like `replaceWhere`), except a `latest_only` spec (Thai gold), which merges on the key: a later run of a day doesn't repeat earlier announcements. The recorded version is found by a commit token in the commit metadata, not by `version()` after the write. Rejects go to `raw/delta/_quarantine/<dataset>` (partition `date`, with `_reject_reason`); a clean re-run deletes that day's rejects. Backfills commit concurrently; delta-rs's conditional PUT on MinIO keeps that safe without a lock (`MinioSettings.delta_storage_options`).
- Staging: `INSERT ... ON CONFLICT (key) DO UPDATE` on the spec's key, and in the same transaction (unless `latest_only`) a DELETE of rows in the batch's partitions whose key the batch no longer has, so staging mirrors raw after a re-run. Staging tables also carry `_ingested_at`, `_source_file` (`<table uri>@v<version>`) and `_loaded_at`.
- `fact_price`: incremental delete+insert on `(asset_id, date_key)`. It selects its batch by **`loaded_at`** (rows loaded since the last build) minus a `fact_loaded_at_overlap` (because `now()` is transaction start time, so late commits carry older timestamps), plus a `fact_lookback_days` lookback, not by price date. Selecting by price date silently dropped backfilled days.

**Validation rules.** `ingestion.pipeline.ingest_window` is the whole ingest task (the DAG only resolves the window and passes XCom), so it is unit-tested. Records are grouped by key first: a key with conflicting copies is quarantined whole, even when one copy fails a row check; otherwise the row check decides. Exact duplicates are collapsed. Quarantine is written *before* `reject_if_too_defective`, which fails the task when more than 5% of distinct rows are defects (`candle_not_closed` doesn't count). For a 1-row-a-day source one bad row is 100%, so the day fails but its reject is kept. An empty batch fails when `allow_empty` is False.

**dbt.** Layers map directly to schemas (`staging`, `intermediate`, `marts`) through `macros/generate_schema_name.sql`, which drops dbt's `<target>_<custom>` prefixing. Staging and intermediate are views; marts are tables. `fact_price` grain is one row per asset per day. Custom generic tests (`positive`, `expression_is_true`, `unique_combination_of_columns`) live in `dbt/tests/generic/`, so the project needs no dbt packages.

**Gaps in the marts.** A return, moving-average window or correlation pair never spans missing data. The `missed_days` macro counts expected closes absent between two observations (calendar days if `dim_asset.trades_on_weekends`, else weekdays), and the marts return NULL when it exceeds `dim_asset.max_missed_days` (0 for daily series, 1 for XAU, 2 for FX holidays). Compute `lag(price_date)` in one CTE and call the macro in the next: Postgres rejects a window function inside its `generate_series` ("window functions are not allowed in functions in FROM"). The Thai premium uses the previous spot/FX close, not the same day's (no look-ahead). Crypto days are bucketed with an explicit `at time zone 'UTC'`. In Docker, dbt runs from a separate venv (`/opt/dbt-venv`) because its pins conflict with Airflow's. When bumping versions, keep `pyproject.toml` `[dbt]` and `docker/airflow/Dockerfile` pinned identically.

## Conventions

- Money is exact everywhere: `Decimal` in Python (parse JSON with `parse_float=Decimal`), `PRICE = decimal128(28, 8)` in Arrow/Delta, `numeric(28, 8)` in Postgres. Never use floats.
- Tests use saved API responses in `tests/fixtures/` and monkeypatch `requests.get` (see `tests/conftest.py`). MinIO tests use a local folder as the bucket. Never let tests hit the network.
- Credentials come only from env vars (`src/ingestion/settings.py`). Defaults point at `localhost`; containers override them with service names (`postgres`, `minio:9000`). The Twelve Data key goes in the `Authorization` header, never in URL params, because the URL leaks into logs. A test asserts this.
- Roles: ingestion and dbt connect as `loader`; Metabase connects as `metabase_reader`, which has `SELECT` on `marts` only (`infra/postgres/init.sh`). Anything the dashboard needs must therefore be in `marts`.
- Source quirks handled in code: Frankfurter snaps non-business days to the previous Friday, so dates outside the window are filtered out. Twelve Data returns HTTP 400 "No data is available" for empty windows, which is treated as empty. Thai gold has latest-only data and can't be backfilled. Weekend spot gold bars are dropped in dbt.
- Secrets in `.env` are required by compose (`${VAR:?}`): an empty `AIRFLOW_JWT_SECRET` makes every task fail.

## Known limitations

- An allowed-empty re-run (or one whose rows are all quarantined) writes nothing, so it does not clear a day that earlier runs loaded. Not fixed because for latest-only Thai gold an empty late run must not wipe the day.
- The first concurrent writes to a brand-new Delta table can fail with `CommitFailedError` (metadata race); Airflow's retries absorb it.
- Thai gold has no history: a day on which no run reaches the mirror is lost for good.

## Course materials

- Course documents live in `docs/course/` (gitignored, local only): `database/` (Database Systems), `data_mining/` (Data Warehouse, ETL, Preprocessing), `databricks/` (Databricks for Data Engineer bootcamp study sheets).
- Read the summaries in `docs/course/notes/` first (start with `notes/README.md`). Open a full PDF only when you need more detail.
- When reviewing or proposing improvements, ground them in these principles and cite the file and section, e.g. `notes/database.md` → Ch2 composite index.
- Explain in Thai to the user; technical terms may stay in English.
