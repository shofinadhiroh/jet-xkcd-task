{{ config(materialized = 'table') }}

with base as (
    select
        {{ dbt_utils.generate_surrogate_key(['comic_num']) }} as comic_key,
        comic_num,
        title,
        safe_title,
        alt,
        img,
        transcript,
        link,
        news,
        published_date,
        cast(format_date('%Y%m%d', published_date) as int64) as published_date_key
    from {{ ref('stg_xkcd_comics') }}
)

select *
from base
