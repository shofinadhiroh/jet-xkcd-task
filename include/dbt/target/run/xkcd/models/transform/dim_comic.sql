
  
    

    create or replace table `jet100-482301`.`xkcd`.`dim_comic`
      
    
    

    OPTIONS()
    as (
      with src as (
  select
    cast(num as int64) as comic_num,
    title as title,
    safe_cast(year as int64) as y,
    safe_cast(month as int64) as m,
    safe_cast(day as int64) as d
  from `jet100-482301`.`xkcd`.`xkcd_comics`
),

dedup as (
  -- keep latest record per comic_num if duplicates exist
  select
    comic_num,
    any_value(title) as title,
    any_value(date(y, m, d)) as published_date
  from src
  group by comic_num
)

select
  to_hex(md5(cast(coalesce(cast(comic_num as string), '_dbt_utils_surrogate_key_null_') as string))) as comic_key,
  comic_num,
  title,
  published_date
from dedup
    );
  