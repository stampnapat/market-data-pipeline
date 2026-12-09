-- Every source normalised to one shape: one row per asset_code per day, OHLC
-- (+ optional volume / dealer bid-ask). fact_price only adds surrogate keys on top.
--   crypto     : real daily OHLCV rolled up from hourly candles
--   fx         : one ECB fixing per business day -> O = H = L = C = rate
--   spot gold  : daily OHLC bar (USD per troy ounce), no volume
--   Thai gold  : day's last announcement; close = dealer sell price (what a buyer pays)
-- Kept separate from fact_price so a test can check that every row here finds its
-- dimension rows (assert_every_price_row_has_dimensions): fact_price inner-joins the
-- dimensions, and a missing asset or date would otherwise drop rows without an error.

with crypto as (
    select
        asset_code, price_date, open_price, high_price, low_price, close_price,
        volume, null::numeric as bid_price, null::numeric as ask_price,
        observation_count, is_complete_day, loaded_at
    from {{ ref('int_crypto__daily_ohlcv') }}
),

fx as (
    select
        symbol as asset_code, rate_date as price_date,
        rate as open_price, rate as high_price, rate as low_price, rate as close_price,
        null::numeric as volume, null::numeric as bid_price, null::numeric as ask_price,
        1 as observation_count, true as is_complete_day, loaded_at
    from {{ ref('stg_frankfurter__fx_rates') }}
),

gold_spot as (
    select
        asset_code, price_date, open_price, high_price, low_price, close_price,
        null::numeric as volume, null::numeric as bid_price, null::numeric as ask_price,
        1 as observation_count, true as is_complete_day, loaded_at
    from {{ ref('stg_twelvedata__gold_spot') }}
),

thai_gold as (
    select
        asset_code, price_date,
        sell_price_thb as open_price, sell_price_thb as high_price,
        sell_price_thb as low_price, sell_price_thb as close_price,
        null::numeric as volume, buy_price_thb as bid_price, sell_price_thb as ask_price,
        1 as observation_count, true as is_complete_day, loaded_at
    from {{ ref('int_thai_gold__daily_close') }}
)

select * from crypto
union all
select * from fx
union all
select * from gold_spot
union all
select * from thai_gold
