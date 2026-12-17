{#
  Expected closes absent strictly between two observation dates: calendar days for a
  series that trades every day, weekdays for one that doesn't. Two closes are
  "consecutive" when this is at most dim_asset.max_missed_days. Counting calendar days
  instead lets a business-day series hide a missing Thursday and Friday behind a weekend.
#}
{% macro missed_days(prev_date, cur_date, trades_on_weekends) -%}
    case
        when {{ trades_on_weekends }} then {{ cur_date }} - {{ prev_date }} - 1
        else (
            select count(*)::int
            from generate_series({{ prev_date }} + 1, {{ cur_date }} - 1, interval '1 day') as g(d)
            where extract(isodow from g.d) < 6
        )
    end
{%- endmacro %}
