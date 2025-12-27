
  
    

    create or replace table `jet100-482301`.`xkcd`.`dim_date`
      
    
    

    OPTIONS()
    as (
      with comic_dates as (
  select distinct
    date(
      safe_cast(year as int64),
      safe_cast(month as int64),
      safe_cast(day as int64)
    ) as date_value
  from `jet100-482301`.`xkcd`.`xkcd_comics`
  where year is not null and month is not null and day is not null
),

final as (
  select
    cast(format_date('%Y%m%d', date_value) as int64) as date_key,
    date_value as date,
    extract(year from date_value) as year,
    extract(month from date_value) as month,
    extract(day from date_value) as day,
    extract(dayofweek from date_value) as day_of_week
  from comic_dates
)

select * from final
    );
  