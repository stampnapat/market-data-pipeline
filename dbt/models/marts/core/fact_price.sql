{{
    config(
        materialized='incremental',
        unique_key=['asset_id', 'date_key'],
        on_schema_change='fail'
    )
}}

-- Daily price fact. Grain: one row per asset per day.
-- The normalised rows come from int_prices__daily_unioned; this model adds the
-- surrogate keys. Inner joins are safe because assert_every_price_row_has_dimensions
-- fails the build if any row has no matching dim_asset / dim_date row.
-- Incremental: each run re-processes every (asset, day) whose source rows were loaded
-- after the previous build, however old the day is (a backfill of last quarter is
-- picked up), plus a short lookback by date. Rows are replaced by delete + insert
-- on the unique key.

select
    d.date_key,
    a.asset_id,
    u.price_date,
    u.open_price,
    u.high_price,
    u.low_price,
    u.close_price,
    u.volume,
    u.bid_price,
    u.ask_price,
    u.observation_count,
    u.is_complete_day,
    u.loaded_at  -- latest load of the source rows behind this value (drives incremental)
from {{ ref('int_prices__daily_unioned') }} u
join {{ ref('dim_asset') }} a on a.asset_code = u.asset_code
join {{ ref('dim_date') }}  d on d.date_day = u.price_date
{% if is_incremental() %}
where u.loaded_at > (select max(loaded_at) from {{ this }})
   or u.price_date >= (select max(price_date) - {{ var('fact_lookback_days') }} from {{ this }})
{% endif %}
