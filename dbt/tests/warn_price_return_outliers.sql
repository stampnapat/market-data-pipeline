{{ config(severity='warn') }}
-- Daily log returns more than `outlier_z_threshold` standard deviations away from the
-- asset's previous 30 returns. A warning for a human, never a filter: an outlier can be
-- a real event (a crash) or a bad tick, and only domain knowledge can tell which.
-- Worth checking because one bad close skews mart_daily_volatility and
-- mart_btc_gold_correlation for the next 30 observations.
-- The mean and SD use the 30 returns BEFORE the day, so an outlier can't widen the
-- band that is supposed to catch it.
with returns as (
    select
        a.asset_code,
        f.price_date,
        f.close_price,
        -- same rule as mart_daily_volatility: no return across a run of missing days
        case when f.price_date - lag(f.price_date) over w <= a.max_return_gap_days
            then ln(f.close_price / lag(f.close_price) over w) end as log_return
    from {{ ref('fact_price') }} f
    join {{ ref('dim_asset') }} a using (asset_id)
    window w as (partition by f.asset_id order by f.price_date)
),

scored as (
    select
        *,
        avg(log_return)         over prev30 as mean_30,
        stddev_samp(log_return) over prev30 as sd_30,
        count(log_return)       over prev30 as n_30
    from returns
    window prev30 as (
        partition by asset_code order by price_date
        rows between 30 preceding and 1 preceding
    )
)

select
    asset_code,
    price_date,
    close_price,
    round(100 * log_return, 3)                       as return_pct,
    round(((log_return - mean_30) / sd_30)::numeric, 2) as z_score
from scored
where n_30 = 30
  and sd_30 > 0
  and abs(log_return - mean_30) > {{ var('outlier_z_threshold') }} * sd_30
