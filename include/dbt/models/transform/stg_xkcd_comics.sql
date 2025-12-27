{{ config(
    materialized     = 'incremental',
    unique_key       = 'comic_num',
    on_schema_change = 'sync'
) }}

with src as (
    select
        cast(num as int64)        as comic_num,
        title,
        safe_title,
        alt,
        img,
        transcript,
        link,
        news,
        safe_cast(year  as int64) as year,
        safe_cast(month as int64) as month,
        safe_cast(day   as int64) as day,
        date(
            safe_cast(year  as int64),
            safe_cast(month as int64),
            safe_cast(day   as int64)
        )                         as published_date
    from {{ source('xkcd', 'xkcd_raw') }}
    {% if is_incremental() %}
      where safe_cast(num as int64) > (
        select coalesce(max(comic_num), 0)
        from {{ this }}
      )
    {% endif %}
),

dedup as (
    -- keep one row per comic_num in case of duplicates
    select
        comic_num,
        any_value(title)        as title,
        any_value(safe_title)   as safe_title,
        any_value(alt)          as alt,
        any_value(img)          as img,
        any_value(transcript)   as transcript,
        any_value(link)         as link,
        any_value(news)         as news,
        max(year)               as year,
        max(month)              as month,
        max(day)                as day,
        max(published_date)     as published_date
    from src
    group by comic_num
),

final as (
    select
        comic_num,
        title,
        safe_title,
        alt,
        img,
        transcript,
        link,
        news,
        year,
        month,
        day,
        published_date
    from dedup
    where published_date is not null
)

select *
from final