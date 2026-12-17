# Market Data Pipeline: crypto, FX and Thai gold

[![CI](https://github.com/stampnapat/market-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/stampnapat/market-data-pipeline/actions/workflows/ci.yml)

An end-to-end **batch data pipeline** that ingests Binance crypto candles, spot gold,
USD/THB reference rates and Thai 96.5% gold prices every day, lands them as Delta Lake tables in an
S3-compatible lake, loads them into a Postgres warehouse and models them with dbt
into a star schema and analytical marts for a Metabase dashboard.

Everything runs locally and free with `docker compose up`. The focus is data
engineering practice: **idempotent loads, backfills, layered modelling, data
quality gates, data-aware orchestration and CI**, not just charts.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        B[Binance REST API<br/>BTC, ETH 1h klines]
        G[Twelve Data API<br/>XAU/USD daily]
        F[Frankfurter API<br/>ECB USD/THB]
        T[Thai gold JSON mirror<br/>Gold Traders Assoc.]
    end

    subgraph Airflow["Airflow 3 (LocalExecutor)"]
        I["Ingestion DAGs<br/>one per sources.yml entry<br/>fetch → validate → write"]
        D["dbt_transform DAG<br/>triggered by Assets"]
    end

    subgraph Lake["MinIO (raw / bronze)"]
        R["Delta tables<br/>delta/dataset, partitioned by symbol, date"]
        Q["delta/_quarantine/dataset<br/>rejected rows + reason"]
    end

    subgraph Warehouse["PostgreSQL warehouse"]
        S["staging<br/>upserted tables + stg_ views"]
        N["intermediate<br/>daily roll-ups"]
        M["marts<br/>fact_price, dim_asset, dim_date<br/>moving averages, volatility"]
    end

    MB[Metabase<br/>read-only on marts]

    B & G & F & T --> I
    I --> R & Q
    R -->|upsert ON CONFLICT| S
    I -.->|"Asset ingested.*"| D
    D -->|dbt build| N --> M
    S --> N
    M --> MB
```

| Layer | Where | What |
|---|---|---|
| Raw (bronze) | MinIO `raw/delta/` | Delta table per dataset, partitioned by `(symbol, date)`; a run replaces its partitions in one commit |
| Staging | Postgres `staging` | Python-loaded tables (upsert on natural key) + dbt `stg_` views |
| Intermediate | Postgres `intermediate` | hourly → daily OHLCV, last Thai gold announcement per day |
| Marts (gold) | Postgres `marts` | star schema + analytical marts, the only schema Metabase can read |

## Data sources

| Source | Data | Cadence | Notes |
|---|---|---|---|
| [Binance](https://developers.binance.com/docs/binance-spot-api-docs/rest-api) `/api/v3/klines` | BTCUSDT, ETHUSDT 1h OHLCV | daily, 24 candles/day | no key; open candles are rejected at ingestion |
| [Frankfurter](https://frankfurter.dev) | USD/THB (ECB reference rate) | business days | no key; API snaps weekends to Friday, which we filter out |
| Third-party mirror of the [Gold Traders Association](https://www.goldtraders.or.th) | 96.5% gold bar and ornament, dealer buy/sell | last announcement per day | association site is client-rendered with no public API; **latest only, no history** |
| [Twelve Data](https://twelvedata.com/docs/market-data/time-series) `/time_series` | XAU/USD spot gold | business days | free API key in `.env`, 8 requests/min; key sent in a header; flat weekend bars dropped in dbt |

Current volumes: 90+ days of hourly candles and of daily gold and FX, Thai gold
captured on 14 of the 43 days from 2026-11-05 to 2026-12-17 (see the gaps below).

## Quick start

Requirements: Docker Desktop (≥ 6 GB RAM for Docker), Python 3.12 and
[uv](https://docs.astral.sh/uv/) for local development.

```bash
git clone https://github.com/stampnapat/market-data-pipeline.git
cd market-data-pipeline
cp .env.example .env                 # replace every change_me_* value and generate the
                                     # three empty secrets (commands are in the file)
docker compose up -d                 # Postgres, MinIO, Airflow, Metabase
docker compose ps                    # wait until everything is healthy
```

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Metabase | http://localhost:3000 | created on first visit, see [docs/metabase.md](docs/metabase.md) |

Ports are bound to `127.0.0.1` only.

### Load history (backfill)

In Airflow, unpause `binance_klines`, `fx_rates`, `gold_spot`, `thai_gold`, `dbt_transform`
and `data_checks`, then:

```bash
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id binance_klines --from-date 2026-08-07 --to-date 2026-11-04
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id fx_rates --from-date 2026-08-07 --to-date 2026-11-04
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id gold_spot --from-date 2026-08-07 --to-date 2026-11-04
```

The DAGs use `catchup=False`, so a day the stack was down for is not filled in by
itself: `data_checks` turns red on the missing crypto day, and the same command with
that day's range (add `--reprocess-behavior failed` to retry a failed run) fills it.

Each run fetches exactly its UTC day. `dbt_transform` runs automatically after
loads. Re-running a range is safe (see *Idempotency*). The Thai gold source has
no history, so it can't be backfilled. A Thai gold run that starts late keeps the
newer announcement it finds instead of nothing, so only the days the machine was off
are lost, not the day it comes back.

### Dashboard

![Market Overview dashboard in Metabase](docs/images/dashboard.png)

Eleven questions over the `marts` schema: latest snapshot, BTC / ETH / gold with 7- and
30-day moving averages, BTC-gold correlation, volatility, daily returns, USD/THB, Thai
gold buy/sell, Thai premium over spot and data freshness. Follow
[docs/metabase.md](docs/metabase.md) to connect Metabase as `metabase_reader`, then
build the dashboard from code with `python scripts/setup_metabase.py`.

Thai dealers publish during the Bangkok day, before that day's spot close and ECB fix
exist, so the premium compares each Thai price with the latest spot and FX close
*before* its date (at most 4 days old): Friday's for a Saturday, Sunday or Monday.
Using the same day's close would let the premium see moves the dealers couldn't have.

The straight segments in the Thai gold charts are real gaps, not interpolated data:
10–20 November, 23–24 November, 26 November–8 December and 10–12 December. The source
is latest-only, so a day is lost whenever no run reaches it that day: runs that started
late threw days away before the fix described in
[docs/design-review.md](docs/design-review.md#late-thai-gold-runs-threw-data-away), and
on the other days the stack wasn't running.
No daily return is reported across such a gap. The marts count the *expected* closes
missing between two observations (calendar days for crypto and Thai gold, weekdays for
spot gold and FX, via the `missed_days` macro) and leave the return NULL when more than
`dim_asset.max_missed_days` are missing: 0 for daily series, 1 for spot gold and 2 for
FX (exchange holidays such as Good Friday and Easter Monday). Counting calendar days
instead would let a missing Thursday and Friday hide behind a weekend. A 6% move over
two weeks is not one day's move, and counting it as one would inflate the volatility.
The same rule leaves moving averages NULL while their window spans a gap, and keeps
gaps out of the BTC-gold correlation.

### Local development

```bash
uv venv --python 3.12 .venv && source .venv/bin/activate
uv pip install -e ".[dev,dbt]"
set -a; source .env; set +a

pytest                                 # unit tests, no network or services (integration tests need .env)
ruff check . && ruff format --check .
cd dbt && dbt build --profiles-dir .   # models + data tests against local Postgres
dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir . --port 8081
```

## Project structure

```
config/sources.yml        one entry per dataset → one ingestion DAG
dags/
  ingest_sources.py       DAG factory: fetch → validate → MinIO → staging (+ Asset)
  dbt_transform.py        dbt build, scheduled on Assets
  data_checks.py          daily source freshness + missing-day check, on a clock
  pipeline_assets.py      shared Asset definitions
src/ingestion/
  datasets.py             DatasetSpec: key, schema, staging DDL, row checks per dataset
  sources/                Source contract + Binance, Twelve Data, Frankfurter, Thai gold, registry
  validation.py           row rules, dedup, quarantine, failure threshold
  storage/delta.py        Delta raw layer: atomic partition overwrite, versioned reads
  storage/postgres.py     generic upsert loader (one transaction per run)
dbt/
  models/staging/         sources + stg_ views (rename, cast, derive)
  models/intermediate/    daily OHLCV roll-up, Thai gold daily close
  models/marts/core/      fact_price, dim_asset, dim_date
  models/marts/analytics/ moving averages, volatility, BTC-gold correlation, Thai premium
  tests/                  generic + singular data tests
  seeds/                  asset_reference.csv
tests/                    pytest with saved API responses (fixtures/)
infra/postgres/init.sh    databases, layer schemas, least-privilege roles
scripts/                  completeness check, CI table setup, Metabase dashboard-as-code,
                          one-off raw Parquet → Delta migration
.github/workflows/ci.yml  ruff, pytest, dbt build on a fresh Postgres
```

## Data model

```mermaid
erDiagram
    dim_asset ||--o{ fact_price : "asset_id"
    dim_date  ||--o{ fact_price : "date_key"
    dim_asset {
        int asset_id PK
        text asset_code
        text asset_class
        text quote_currency
        text price_unit
        int observations_per_year "annualizes volatility"
        bool trades_on_weekends "weekday-only series if false"
        int max_missed_days "missing expected closes a return may span"
    }
    dim_date {
        int date_key PK "YYYYMMDD"
        date date_day
        int day_of_week
        bool is_weekend
    }
    fact_price {
        int date_key FK, UK "unique (asset_id, date_key)"
        int asset_id FK, UK
        numeric open_price
        numeric high_price
        numeric low_price
        numeric close_price
        numeric volume
        numeric bid_price
        numeric ask_price
        bool is_complete_day
        timestamptz loaded_at "incremental watermark"
    }
```

`fact_price` grain: **one row per asset per day**. Sources with different
granularity are normalised: crypto rolls hourly candles up to real daily OHLCV;
FX has one fixing per business day (O = H = L = C); Thai gold keeps the day's last
announcement with dealer buy/sell as bid/ask. It is an **incremental** model
(delete + insert on `(asset_id, date_key)`) that re-processes every day whose source
rows were loaded since the last build, plus a 3-day lookback by date.

Analytical marts: `mart_moving_averages` (7/30-observation SMAs, NULL until the
window is full, trend label), `mart_daily_volatility` (daily return, intraday
range, 30-observation volatility of log returns, annualized with 365 or 252),
`mart_btc_gold_correlation` (30-observation correlation of BTC and gold log returns
on days both trade) and `mart_thai_gold_premium` (Thai bar sell price vs. spot value
in THB: XAU × USDTHB × 15.244 g × 0.965 / 31.1035 g per oz, as-of joined to the
previous spot and FX close at most 4 days old).

What the data shows (5 November to 16 December 2026):

| Metric | Value |
|---|---|
| Thai gold bar premium over the previous spot close | about **+0.41 %** on average (~250 THB per baht-weight), over the 13 days captured; it swings about ±1 % day to day because spot moves before Thai dealers reprice |
| 30-day correlation, BTC vs. gold daily returns | **0.38** on average (range 0.09 to 0.62) |
| Annualized volatility | gold ~25 %, BTC ~45 %, ETH ~54 %, USD/THB ~5 % |

## Data quality

| Where | Check | On failure |
|---|---|---|
| Ingestion | required fields, price > 0, low ≤ open/close ≤ high, volume ≥ 0, candle closed, sell ≥ buy | row goes to the dataset's quarantine Delta table with a reason |
| Ingestion | exact duplicates collapsed; conflicting duplicates on the key quarantined, every copy, even one that fails a row check | |
| Ingestion | > 5 % of distinct rows defective, or an unexpectedly empty batch | **task fails** (loud, not silent), after the rejects are written to quarantine, so a failed day still shows why |
| Postgres | primary key on every staging table | upsert can't create duplicates |
| dbt | unique / not_null / accepted_values / relationships on keys and FKs | `dbt build` stops downstream models |
| dbt | composite-key uniqueness, `positive`, OHLC consistency, FX never on weekends | |
| dbt | every source row finds its `dim_asset` and `dim_date` row (fact_price inner-joins them) | build fails instead of rows silently dropping |
| dbt | no missing crypto day (calendar LEFT JOIN) | a warning inside `dbt build` (the marts are gap-aware, so a gap must not freeze them); the daily `data_checks` DAG runs it as an error |
| dbt | 24 candles per day (warn), FX plausibility band (warn) | |
| dbt | daily return more than 4 SD from the previous 30 returns (warn) | flagged for a human, never removed: the first hits were the real BTC/ETH sell-off of 3–4 Dec 2026 |
| dbt | source freshness per cadence (Binance 26 h, FX 4 days, spot gold 4 days, Thai gold 3 days) | red task in the `data_checks` DAG, which runs daily at 03:00 UTC on a clock, so it also catches a pipeline that stopped delivering entirely |

## Design decisions and trade-offs

**PostgreSQL over DuckDB.** Airflow tasks, dbt and Metabase read and write
concurrently; DuckDB is a single-writer file and needs a community Metabase driver.
Postgres is slower for scans, which doesn't matter at this volume.

**No Spark.** About 17k rows a year. Spark would add a cluster's worth of
complexity for no benefit; the medallion layout and MERGE semantics carry over
without it.

**Idempotency at every layer.** A run replaces its `(symbol, date)` partitions
of the raw Delta table; staging upserts on the natural key inside one
transaction; `fact_price` deletes and re-inserts its keys. Re-running a 90-day
backfill left row counts unchanged and produced no duplicate keys.

**Delta Lake without Spark.** The raw layer started as plain Parquet files, one per
`(symbol, date)`, which have no transactions: a run that failed half-way could leave one
symbol's file rewritten and not the other. It is now one Delta table per dataset, written
with `delta-rs` (the `deltalake` Python package), so no JVM or Spark cluster is needed:

- A run replaces all of its partitions with **one** predicate overwrite (Databricks'
  `replaceWhere`), so readers see either the whole run or none of it.
- `load_to_staging` reads the **table version** that `ingest_to_raw` recorded (time
  travel), so a retried load reads the same snapshot, and staging's `_source_file` keeps
  `…/delta/<dataset>@v<N>` as lineage.
- Backfills commit up to four runs to the same table at once. delta-rs creates each log
  entry with a conditional PUT, which MinIO supports, so no DynamoDB lock is needed:
  32 concurrent commits against the local MinIO lost none.

Old versions keep their files until they are vacuumed. Four months of all sources take
about 12 MB, so this is left manual
(`DeltaTable(uri).vacuum(retention_hours=168, dry_run=False)`).
The old Parquet files were copied in once by a migration script (removed after the
switch, since re-running it would overwrite newer Delta data). That matters for
latest-only Thai gold: those files were its only raw history.

**Replace or merge.** Most sources deliver whole (symbol, day) partitions, so a run
replaces its partitions in raw *and* deletes from staging the rows of those partitions
it no longer has (a row now quarantined, say), in the same transaction as the upsert:
staging mirrors raw. Thai gold is latest-only: a later run of a day sees only the newest
announcement, so raw merges on the key and staging never deletes (`DatasetSpec.latest_only`).
Each commit is tagged with a token, and the version recorded for lineage is the one
carrying that token, not whatever version the table reached next under concurrent
backfills.

**One file per symbol per day (small files).** 24 rows per partition is the classic
small-file problem, accepted because it makes "re-run one day" a single overwrite
and lets backfill runs proceed in parallel without contention. Delta's `OPTIMIZE`
can't merge files across `(symbol, date)` partitions, so at scale the fix would be
coarser partitions (by month) rather than compaction.

**Config-driven sources.** A `DatasetSpec` holds everything that differs per
dataset (key, schema, DDL, row checks, whether empty is normal). Validation,
storage, loading and the DAG factory are generic, so adding FX and Thai gold
needed a source class and a YAML entry, and no new DAG code.

**Interval timetable.** The run for day D starts after D ends, with
`data_interval_start/end` = D 00:00 to D+1 00:00 UTC, so a day is only fetched
once all its candles are closed. In Airflow 3 a manual trigger has no data interval,
so the task falls back to the previous complete UTC day (`ingestion.windows`); we use
`airflow backfill create` for history.

**Asset-triggered dbt.** `dbt_transform` runs when any ingestion DAG reports new
rows instead of at a guessed time. OR rather than AND, so a failing Thai gold
mirror doesn't hold back crypto marts; extra runs are cheap because dbt is
incremental and idempotent. dbt runs from its own virtualenv because dbt-core and
Airflow pin conflicting dependencies; versions are pinned identically in the image
and `pyproject.toml`.

**Exact numbers.** Prices are `Decimal` in Python, `decimal128(28, 8)` in Arrow and Delta
and `numeric(28, 8)` in Postgres; JSON floats are parsed straight to `Decimal`.

**Least privilege and secrets.** Credentials come only from `.env` (git-ignored)
via environment variables. Ingestion and dbt use `loader`; Metabase uses
`metabase_reader`, which can only `SELECT` from `marts`.

## Lessons from building it

A later review found eleven more problems, three of which could lose data silently; see
[docs/design-review.md](docs/design-review.md) for each one, its fix and how it was verified.


- Airflow passes `pendulum` datetimes; `(end - start) / timedelta` failed in Airflow
  but passed locally. Now covered by a regression test.
- A completeness query using `GROUP BY` on existing rows reported zero gaps while a
  whole day was missing. Gaps can only be found by LEFT JOINing a full calendar;
  that check is now a dbt test.
- The same gap, one step later: a close-to-close return taken over the previous *row*
  turned 13 missing Thai gold days into a single "daily" return of 6.12%. Returns now
  need the previous close to be within the asset's normal cadence, covered by a dbt
  unit test.
- The official MinIO images were withdrawn from Docker Hub; the stack uses a
  maintained Chainguard build.
- `pip` installed a dbt-core release candidate in the image while local had 1.12.6,
  until both were pinned.
- The Twelve Data key travelled as a URL parameter, so an HTTP error printed it into an
  Airflow task log. It now goes in the `Authorization` header and a test asserts it is
  absent from the request parameters; the leaked log lines were scrubbed.
- The live API answered a window without bars with HTTP 400 "No data is available",
  which made backfill tasks fail and retry. It is now an empty result.
- `fact_price` first selected its incremental batch by *price date* (last 3 days).
  Testing the gold marts with a synthetic 90-day backfill showed only 3 of 65 days
  reaching the fact table: old-dated backfills were silently skipped. It now selects
  by *load time* (`loaded_at`), and the same test passes all 65 days.
- That `loaded_at` watermark still had a gap: Postgres `now()` is the time the load
  transaction *started*, and MVCC hides rows until they commit. A load that started before
  a dbt build and committed after it carried a timestamp older than the watermark, so an
  old-dated row was skipped for good (reproduced by back-dating one row). The watermark
  now has a 1-hour overlap; re-processing it is harmless because the fact is delete + insert.
- The README promised that a manual trigger fetches the previous complete day, but in
  Airflow 3 a manually triggered run has no logical date and so no data interval: every
  ingestion task died with `KeyError: 'data_interval_start'`. Found by pressing Trigger;
  the fallback is now explicit and unit-tested.

## Future work

- A bulk backfill mode for rate-limited APIs: one request can return 90 days, while the
  per-day DAG needs 90 requests (about 12 minutes on the free plan). Per-day runs were
  kept because they reuse the daily code path and stay idempotent per day.
- **Streaming**: Redpanda + Binance WebSocket aggregated into 1-minute candles with
  windows and watermarks in the same warehouse.
- Scheduled `OPTIMIZE` and `VACUUM` on the raw Delta tables, if they ever grow.
- A first-party Thai gold source with history, replacing the third-party mirror.
- Seed CI's Postgres with fixture data so dbt tests run against real values.
- Alerting (Slack or email) on task failure and stale sources.
- Separate MinIO access key for ingestion instead of the root user.
