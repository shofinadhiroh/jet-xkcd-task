{{ config(materialized = 'table') }}

with joined as (
    select
        c.comic_key,
        d.date_key,
        d.date,
        c.comic_num,
        c.title,
        c.published_date,
        -- synthetic metrics for the case study
        cast(1000 * rand() as int64) as views,
        cast(length(c.title) * 5 as numeric) as cost_eur,
        cast(round(1 + rand() * 9, 1) as numeric) as review_score
    from {{ ref('dim_comic') }} c
    join {{ ref('dim_date') }} d
      on d.date = c.published_date
)

select
    comic_key,
    date_key,
    views,
    cost_eur,
    review_score
from joined