-- 7- and 30-observation simple moving averages of the daily close, per asset.
-- Windows count price observations: crypto trades every day (= calendar days),
-- FX and gold only on business days. A window that isn't full yet returns NULL
-- instead of a misleading average of fewer points. So does a window with a hole in it:
-- if more than dim_asset.max_missed_days expected closes are missing between two neighbours
-- (e.g. a run of missing Thai gold days), seven rows can span a month, which isn't a
-- 7-day average.
with prices as (
    select
        f.asset_id,
        a.asset_code,
        a.asset_class,
        f.price_date,
        f.close_price,
        a.trades_on_weekends,
        a.max_missed_days,
        lag(f.price_date) over w as prev_date
    from {{ ref('fact_price') }} f
    join {{ ref('dim_asset') }} a using (asset_id)
    window w as (partition by f.asset_id order by f.price_date)
),

gaps as (
    -- 1 when this close is too far from the previous one to sit in the same window
    select
        *,
        case when {{ missed_days('prev_date', 'price_date', 'trades_on_weekends') }}
                > max_missed_days
            then 1 else 0 end as gap_before
    from prices
),

windowed as (
    select
        *,
        avg(close_price) over w7   as avg_7,
        count(*)         over w7   as n_7,
        sum(gap_before)  over g7   as gaps_7,
        avg(close_price) over w30  as avg_30,
        count(*)         over w30  as n_30,
        sum(gap_before)  over g30  as gaps_30
    from gaps
    window
        w7  as (partition by asset_id order by price_date rows between 6 preceding and current row),
        w30 as (partition by asset_id order by price_date rows between 29 preceding and current row),
        -- a gap before the window's first row doesn't matter, so look one row less far
        g7  as (partition by asset_id order by price_date rows between 5 preceding and current row),
        g30 as (partition by asset_id order by price_date rows between 28 preceding and current row)
)

select
    asset_id,
    asset_code,
    asset_class,
    price_date,
    close_price,
    case when n_7  = 7  and gaps_7  = 0 then round(avg_7, 8)  end   as ma_7,
    case when n_30 = 30 and gaps_30 = 0 then round(avg_30, 8) end   as ma_30,
    case
        when n_30 < 30 or gaps_30 > 0 then null
        when avg_7 > avg_30 then 'up'
        else 'down'
    end                                             as trend  -- short MA above long MA = uptrend
from windowed
