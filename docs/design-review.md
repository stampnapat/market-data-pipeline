# Design review: silent failures found and fixed

This pipeline loads crypto, FX, spot gold and Thai gold prices every day: Airflow
writes raw data to MinIO, upserts it into Postgres staging, and dbt builds the marts
behind a Metabase dashboard (see the [README](../README.md)). A review of it, and running
it again after a stretch offline, turned up eleven problems. The worst three lose data
silently: no test fails and no task errors while rows go missing. One of them had already
cost real Thai gold prices; the other two were found before any loss was observed. All
eleven are fixed.
[How each fix was verified](#how-each-fix-was-verified) is at the end.

| Issue | Impact | Fix |
|---|---|---|
| Inner joins to dimensions | Fact rows dropped from 2028, or for any unseeded symbol | Test every row against both dimensions before the join; extend `dim_date` |
| Watermark vs. late commits | Backfilled rows skipped for good | 1-hour overlap on the `loaded_at` watermark |
| Late Thai gold runs | Unrecoverable days of a latest-only source | Keep announcements newer than the window's start |
| Manual triggers | Every ingestion DAG crashed | Fall back to the previous complete UTC day |
| New seed column | Scheduled `dbt build` broke in existing environments | Seed always full-refreshes |
| Index on an existing table | dbt's `indexes` config never applied | Post-hook macro creates it if missing |
| Grain only tested | Duplicates caught only after the fact | Unique index on `(asset_id, date_key)` |
| Annualizing by class | Wrong volatility scale for Thai gold | Observations per year on each asset |
| `_loaded_at` always bumped | Unchanged data re-processed | Update only rows whose values changed |
| No outlier check | One bad tick skews the 30-observation rolling volatility and correlation | Warn when \|z\| > 4 against the previous 30 returns |
| Additivity undocumented | `SUM(price)` looks valid in BI | Periodic-snapshot docs and `meta.additivity` |

## Rows that disappeared without an error

All three bugs in this section passed every test without a single task error.
Nothing failed; rows simply never arrived. That is worse than a crash: a crash gets
fixed the same day, while silent loss is found months later, if ever.

### Fact rows dropped by an inner join

`fact_price` gets its surrogate keys by inner-joining the normalised prices to
`dim_asset` and `dim_date`. A row with no matching dimension row is dropped without a
trace, and two inputs guaranteed that would happen:

- `dim_date` ended on a hardcoded `2027-12-31`. From 1 January 2028 every new price
  would have vanished from the fact table.
- A symbol added to `config/sources.yml` but not to the asset seed would vanish the
  same way.

The existing `relationships` tests could not catch either case. They check that the
keys in `fact_price` exist in the dimensions, but a dropped row has no keys to check:
the test runs after the loss.

The fix moves the union of all sources into its own model, `int_prices__daily_unioned`,
and checks that model *before* the join. The test has error severity, so a failure stops
`dbt build` before `fact_price` and everything downstream of it is built:

```sql
-- tests/assert_every_price_row_has_dimensions.sql
select u.asset_code, u.price_date
from {{ ref('int_prices__daily_unioned') }} u
left join {{ ref('dim_asset') }} a on a.asset_code = u.asset_code
left join {{ ref('dim_date') }}  d on d.date_day   = u.price_date
where a.asset_id is null or d.date_key is null
```

`dim_date` now runs to one year past the build date. Shrinking the calendar on purpose
made the new test fail, listing the 84 price rows that fell outside it.

The classic alternative is an "unknown" dimension member (key `-1`) that unmatched rows
join to. It keeps every row, but it doesn't fit an incremental fact that replaces rows
with delete + insert on `(asset_id, date_key)`: once the seed is fixed, the rows parked
under `-1` are never deleted and stay behind as orphans unless an extra cleanup step
removes them. Failing the build is blunter, but it leaves nothing to clean up.

### The incremental watermark skipped late commits

`fact_price` is incremental: each build picks up source rows whose `loaded_at` is newer
than the newest one already in the fact. That `loaded_at` comes from staging's
`_loaded_at` column, which the loader stamps with `now()`.

In Postgres, `now()` is the time the transaction *started*, not when it committed, and
under MVCC no other session sees a row until its transaction commits. A load that
started before a dbt build and committed after it is invisible to that build, yet it
carries a timestamp older than the watermark the build just recorded. On the next build
the row fails `loaded_at > watermark` and is skipped for good. A 3-day lookback on the
price date hid this for daily runs; backfills of older days, with several loads running
while dbt builds, were exposed.

```sql
-- before
where u.loaded_at > (select max(loaded_at) from {{ this }})
-- after
where u.loaded_at > (select max(loaded_at) from {{ this }})
                    - interval '{{ var("fact_loaded_at_overlap") }}'  -- 1 hour
```

Stamping rows with `clock_timestamp()` would not fix it: a statement's clock time still
isn't commit order, so a slow transaction can still commit "in the past". The usual
answer is an overlap window, the same idea as a streaming watermark: re-read a margin
wider than the longest load transaction. Staging is written only by the ingestion
tasks, and an ingestion task is killed after 10 minutes,
which closes its connection and rolls its transaction back, so the 1-hour margin leaves
plenty of headroom. Re-reading it is harmless because the fact replaces rows by key with
delete + insert.

### Late Thai gold runs threw data away

Thai gold prices come from a mirror that serves only the latest announcement. There is
no history, so a day that isn't captured while it is current can never be backfilled.

Each ingestion run fetches its own UTC day and ignored anything outside it. When a run
started late because the machine had been off, the mirror already showed the next day's
announcement, so the run rejected it as outside the window and stored nothing. If the
machine went off again before the next scheduled run, that day was lost too, and source
freshness stayed red in the meantime.

The source now keeps any announcement newer than the window's start, under its real
`announced_at`:

```python
# before
if not start <= announced_at < end:
    return []
# after
if announced_at < start:
    return []  # older than the window: genuinely no data for it
if announced_at >= end:
    log.warning("Run is late ... keeping the newer announcement instead")
# either way the announcement's records are returned and loaded
```

Re-running stays idempotent because staging is keyed on `(symbol, announced_at)`, and
the daily-close model keeps the last announcement captured for each day. A late run now
keeps whatever the mirror shows when it starts, so the day the machine comes back is no
longer lost; announcements the mirror replaced while it was off are still gone. (A daily
run only ever sees one snapshot, so intraday announcements were never captured anyway.)

## Failures hiding in operations

These three only fail outside a fresh CI database: in a long-lived environment, or on a
code path nobody runs day to day, like a manual trigger. CI stayed green for all of them.

### Manual triggers crashed every ingestion DAG

In Airflow 3 a manually triggered run has no logical date and therefore no data
interval, so every ingestion task failed with `KeyError: 'data_interval_start'`. The
fallback, the previous complete UTC day, now lives in `ingestion.windows.resolve_window`
instead of the DAG file. Because it sits in the plain Python package, it is unit-tested
without Airflow, including a run started on a Bangkok morning, when the UTC date is still
the day before.

### A new seed column broke the scheduled build

Adding `observations_per_year` to the asset seed made `dbt build` fail in every
environment that already had the seed table, because dbt reloads a seed into the
existing table and that table had no such column. The seed has six rows, so it is now
set to `+full_refresh: true` and is dropped and reloaded on every build. No view reads
the seed table; `dim_asset` copies it into its own table at build time, so dropping and
reloading the seed breaks nothing.

### An index that existing environments would never get

`fact_price` gained a unique index on `(asset_id, date_key)` (see the next section).
dbt's `indexes` config was the obvious tool, but dbt applies it to an incremental model
only when it creates the table, so the table already running in every environment would
never have received it. The index is created instead by a post-hook macro,
`ensure_unique_index`, which runs on every build and adds the index only if that exact
table has no unique index on those columns yet.

## Making the numbers trustworthy

### The fact table's grain is enforced by the database

`fact_price` has one row per asset per day, but only a dbt test said so, and a test
reports duplicates after they are written. A unique index on `(asset_id, date_key)` now
makes Postgres reject a duplicate row outright.

### Volatility was annualized by asset class

Annualized volatility used √365 for crypto and √252 for everything else. Thai gold is a
`precious_metal` like spot gold, but its dealers publish on weekends too, so it would have
been scaled as a business-day series. The observation count per year is now an attribute
of each asset in `dim_asset`.

### `_loaded_at` meant "last touched", not "last changed"

Every re-run of a day rewrote its staging rows and bumped `_loaded_at`, even when the
source sent identical data, so the incremental fact re-processed entire backfill ranges
that hadn't changed. The upsert now updates a row only when one of its values differs.
An integration test against real Postgres shows that an identical re-run leaves rows and
their `_loaded_at` untouched while a changed value is updated; it fails against the old
upsert.

### Outliers are flagged against the 30 returns before them

A warn-level test flags any daily log return more than 4 standard deviations from the
asset's previous 30 returns. The mean and standard deviation leave out the day being
tested, so an outlier can't widen the band that is meant to catch it.

### Prices are documented as non-additive

`fact_price` is a periodic snapshot: it records each price once a day. Its prices are
non-additive, so `SUM(close_price)` over days or assets means nothing, yet a BI tool will
compute it happily. Each measure column now states how it aggregates, with a
`meta.additivity` tag.

## How each fix was verified

Each bug was reproduced or confirmed in the data before it was fixed, then checked
again on the running pipeline: a back-dated row, a manual trigger, a full refresh, the
real weekend observations. Where it mattered most, the new test was made to fail first,
against the old code (the upsert) or on deliberately broken input (a shrunk calendar),
because a test that passes either way proves nothing.

## Future work

The raw layer is plain Parquet, which has no transactions: a run that fails halfway can
leave one symbol's file rewritten and not the other's. Writing it as Delta Lake tables
with `delta-rs` would add ACID writes, time travel and `MERGE` without needing Spark.

*Update:* done. Each dataset is now a Delta table, and a run replaces all of its
partitions in one commit; see "Delta Lake without Spark" in the README.
