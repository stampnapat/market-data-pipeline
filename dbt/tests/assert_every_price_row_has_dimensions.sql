-- Every normalised price row must find its asset in dim_asset and its day in dim_date.
-- fact_price inner-joins both, so a symbol added to config/sources.yml but not to
-- seeds/asset_reference.csv, or a day outside dim_date's range, would otherwise
-- vanish from the fact table without any test failing.
select
    u.asset_code,
    u.price_date,
    a.asset_id is null as missing_asset,
    d.date_key is null as missing_date
from {{ ref('int_prices__daily_unioned') }} u
left join {{ ref('dim_asset') }} a on a.asset_code = u.asset_code
left join {{ ref('dim_date') }}  d on d.date_day = u.price_date
where a.asset_id is null or d.date_key is null
