{#-
    One row per calendar day from 2016 to 2018, built with dbt_utils.date_spine
    and enriched with calendar attributes and the holidays seed.
-#}
with spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2016-01-01' as date)",
        end_date="cast('2019-01-01' as date)"
    ) }}
)

select
    spine.date_day::date                                  as date_day,
    extract(year    from spine.date_day)::int             as year,
    extract(quarter from spine.date_day)::int             as quarter,
    extract(month   from spine.date_day)::int             as month,
    to_char(spine.date_day, 'YYYY-MM')                    as year_month,
    trim(to_char(spine.date_day, 'Month'))                as month_name,
    extract(isodow  from spine.date_day)::int             as day_of_week,   -- 1 = Monday
    trim(to_char(spine.date_day, 'Day'))                  as day_name,
    extract(isodow  from spine.date_day) in (6, 7)        as is_weekend,
    holidays.holiday_name is not null                     as is_holiday,
    holidays.holiday_name,
    holidays.holiday_type
from spine
left join {{ ref('br_holidays') }} as holidays
    on holidays.holiday_date = spine.date_day::date
