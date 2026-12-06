{{ config(contract={'enforced': true}) }}

with spine as (
    {{ dbt.date_spine(
        datepart="day",
        start_date="cast('2025-01-01' as date)",
        end_date="cast('2028-01-01' as date)"
    ) }}
),

days as (
    select cast(date_day as date) as date_day from spine
)

select
    cast(extract(year from date_day) * 10000
         + extract(month from date_day) * 100
         + extract(day from date_day) as integer)  as date_key,
    date_day,
    cast(extract(year from date_day) as integer)     as year,
    cast(extract(quarter from date_day) as integer)  as quarter,
    cast(extract(month from date_day) as integer)    as month,
    cast(extract(dayofweek from date_day) as integer) as day_of_week,
    extract(dayofweek from date_day) in (0, 6)       as is_weekend
from days
