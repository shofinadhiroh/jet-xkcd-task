
  
    

    create or replace table `jet100-482301`.`xkcd`.`fct_comic_metrics_daily`
      
    
    

    OPTIONS()
    as (
      with src as (
  select
    cast(num as int64) as comic_num,
    title,
    date(
      safe_cast(year as int64),
      safe_cast(month as int64),
      safe_cast(day as int64)
    ) as published_date
  from `jet100-482301`.`xkcd`.`xkcd_comics`
),

final as (
  select
    to_hex(md5(cast(coalesce(cast(comic_num as string), '_dbt_utils_surrogate_key_null_') as string))) as comic_key,
    cast(format_date('%Y%m%d', published_date) as int64) as date_key,

    cast(rand() * 10000 as int64) as views,

    -- cost: 5 EUR per letter in title (letters only, ignoring spaces/punctuation)
    5 * (
      length(regexp_replace(title, r'[^A-Za-z]', ''))
    ) as cost_eur,

    (rand() * 9.0) + 1.0 as review_score
  from src
)

select * from final
    );
  