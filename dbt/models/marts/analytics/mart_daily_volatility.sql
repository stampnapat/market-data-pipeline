-- Daily returns and volatility per asset.
--   daily_return_pct   : close-to-close change vs the previous observation, NULL when
--                        the two are more than dim_asset.max_return_gap_days apart
--                        (a weekend for business-day series is fine; a run of missing
--                        days is not one day's move, so it gets no return)
--   intraday_range_pct : (high - low) / open, how far price swung within the day
--   volatility_30_pct  : standard deviation of daily log returns over 30 observations,
--                        NULL unless all 30 have a return
--   annualized_vol_pct : volatility_30 * sqrt(dim_asset.observations_per_year)
--                        (365 for calendar-day series, 252 for business-day series)
with prices as (
    select
        f.asset_id,
        a.asset_code,
        a.asset_class,
        a.observations_per_year,
        a.max_return_gap_days,
        f.price_date,
        f.open_price,
        f.high_price,
        f.low_price,
        f.close_price,
        lag(f.close_price) over w as prev_close,
        f.price_date - lag(f.price_date) over w as days_since_prev
    from {{ ref('fact_price') }} f
    join {{ ref('dim_asset') }} a using (asset_id)
    window w as (partition by f.asset_id order by f.price_date)
),

returns as (
    select
        *,
        case when days_since_prev <= max_return_gap_days
            then close_price / prev_close - 1 end  as daily_return,
        case when days_since_prev <= max_return_gap_days
            then ln(close_price / prev_close) end  as log_return
    from prices
),

rolling as (
    select
        *,
        stddev_samp(log_return) over w30  as vol_30,
        count(log_return)       over w30  as n_30
    from returns
    window w30 as (partition by asset_id order by price_date rows between 29 preceding and current row)
)

select
    asset_id,
    asset_code,
    asset_class,
    price_date,
    close_price,
    round(100 * daily_return, 4)                                   as daily_return_pct,
    round(100 * (high_price - low_price) / nullif(open_price, 0), 4) as intraday_range_pct,
    case when n_30 = 30 then round(100 * vol_30, 4) end            as volatility_30_pct,
    case when n_30 = 30 then round(
        100 * vol_30 * sqrt(observations_per_year)::numeric, 2
    ) end                                                          as annualized_vol_pct
from rolling
