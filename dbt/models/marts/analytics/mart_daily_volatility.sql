-- Daily returns and volatility per asset.
--   daily_return_pct   : close-to-close change vs the previous observation, NULL when
--                        more than dim_asset.max_missed_days expected closes are
--                        missing between the two (a weekend for a business-day series
--                        is fine; a run of missing days is not one day's move)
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
        a.max_missed_days,
        a.trades_on_weekends,
        f.price_date,
        f.open_price,
        f.high_price,
        f.low_price,
        f.close_price,
        lag(f.close_price) over w as prev_close,
        lag(f.price_date) over w as prev_date
    from {{ ref('fact_price') }} f
    join {{ ref('dim_asset') }} a using (asset_id)
    window w as (partition by f.asset_id order by f.price_date)
),

gaps as (
    select *, {{ missed_days('prev_date', 'price_date', 'trades_on_weekends') }} as missed
    from prices
),

returns as (
    select
        *,
        case when missed <= max_missed_days
            then close_price / prev_close - 1 end  as daily_return,
        case when missed <= max_missed_days
            then ln(close_price / prev_close) end  as log_return
    from gaps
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
