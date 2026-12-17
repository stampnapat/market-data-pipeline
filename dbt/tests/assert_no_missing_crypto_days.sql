-- Every crypto asset must have a row for every calendar day between its first and last day.
-- Build the full calendar first and LEFT JOIN onto it: grouping only existing rows
-- can never reveal a day that is missing entirely.
--
-- A warning inside `dbt build`: the marts are gap-aware, so a missing day must not stop
-- them (as an error it froze every analytics mart for a week). The `data_checks` DAG runs
-- it again with missing_day_severity=error, so a gap still turns a task red.
{{ config(severity=var('missing_day_severity', 'warn')) }}
with bounds as (
    select asset_id, min(price_date) as first_day, max(price_date) as last_day
    from {{ ref('fact_price') }} f
    join {{ ref('dim_asset') }} a using (asset_id)
    where a.asset_class = 'crypto'
    group by asset_id
),

expected as (
    select b.asset_id, d.date_day
    from bounds b
    join {{ ref('dim_date') }} d on d.date_day between b.first_day and b.last_day
)

select e.asset_id, e.date_day as missing_day
from expected e
left join {{ ref('fact_price') }} f
    on f.asset_id = e.asset_id and f.price_date = e.date_day
where f.asset_id is null
