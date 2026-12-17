-- Rolling 30-observation correlation of daily log returns: BTC vs spot gold.
-- Only days on which BOTH have a close are used (gold doesn't trade on weekends),
-- so a Monday return spans the weekend for both assets alike. A return across missing
-- weekdays (more than spot gold's max_missed_days) is NULL for both: it isn't a daily move.
with closes as (
    select
        f.price_date,
        max(f.close_price) filter (where a.asset_code = 'BTC') as btc_close,
        max(f.close_price) filter (where a.asset_code = 'XAU') as xau_close
    from {{ ref('fact_price') }} f
    join {{ ref('dim_asset') }} a using (asset_id)
    where a.asset_code in ('BTC', 'XAU')
    group by f.price_date
),

common_days as (
    select * from closes where btc_close is not null and xau_close is not null
),

lagged as (
    select
        *,
        lag(price_date) over w as prev_date,
        lag(btc_close)  over w as prev_btc,
        lag(xau_close)  over w as prev_xau
    from common_days
    window w as (order by price_date)
),

returns as (
    select
        l.price_date,
        l.btc_close,
        l.xau_close,
        case when ok then ln(l.btc_close / l.prev_btc) end as btc_log_return,
        case when ok then ln(l.xau_close / l.prev_xau) end as xau_log_return
    from lagged l
    cross join lateral (
        select {{ missed_days('l.prev_date', 'l.price_date', 'a.trades_on_weekends') }}
                   <= a.max_missed_days as ok
        from {{ ref('dim_asset') }} a
        where a.asset_code = 'XAU'
    ) gap
),

rolling as (
    select
        *,
        corr(btc_log_return, xau_log_return) over w30  as corr_30,
        count(btc_log_return)                over w30  as n_30
    from returns
    window w30 as (order by price_date rows between 29 preceding and current row)
)

select
    price_date,
    btc_close,
    xau_close,
    round(100 * btc_log_return, 4)                        as btc_return_pct,
    round(100 * xau_log_return, 4)                        as xau_return_pct,
    case when n_30 = 30 then round(corr_30::numeric, 4) end as correlation_30
from rolling
