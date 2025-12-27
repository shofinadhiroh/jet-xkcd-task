{{ config(materialized = 'table') }}

with dates as (
    select distinct
        published_date as date
    from {{ ref('stg_xkcd_comics') }}
    where published_date is not null
),

final as (
    select
        cast(format_date('%Y%m%d', date) as int64) as date_key,
        date,
        extract(year      from date)           as year,
        extract(month     from date)           as month,
        extract(day       from date)           as day,
        extract(dayofweek from date)           as day_of_week,
        case
            when extract(dayofweek from date) in (1, 7) then true
            else false
        end                                     as is_weekend,
        format_date('%B',   date)              as month_name,
        format_date('%A',   date)              as weekday_name,
        format_date('%Y-%m', date)             as year_month
    from dates
)

select *
from final
order by date