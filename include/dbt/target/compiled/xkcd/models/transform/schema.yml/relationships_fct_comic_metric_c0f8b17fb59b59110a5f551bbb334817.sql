
    
    

with child as (
    select date_key as from_field
    from `jet100-482301`.`xkcd`.`fct_comic_metrics_daily`
    where date_key is not null
),

parent as (
    select date_key as to_field
    from `jet100-482301`.`xkcd`.`dim_date`
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null


