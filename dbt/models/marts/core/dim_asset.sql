-- Asset dimension: one row per tradable thing we track, from a version-controlled seed.
select
    asset_id,
    asset_code,
    asset_name,
    asset_class,
    quote_currency,
    price_unit,
    source_system,
    observations_per_year, -- price observations per year, for annualizing volatility
    trades_on_weekends,    -- false: a close is expected on weekdays only
    max_missed_days        -- expected closes that may be absent between two neighbours and still
                           -- count as consecutive: 0 for daily series, 1-2 for exchange holidays
from {{ ref('asset_reference') }}
