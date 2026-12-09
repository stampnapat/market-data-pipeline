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
    max_return_gap_days    -- widest gap a close-to-close return may span (1 daily, 5 business-day)
from {{ ref('asset_reference') }}
