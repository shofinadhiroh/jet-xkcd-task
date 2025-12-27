select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

with child as (
    select comic_key as from_field
    from `jet100-482301`.`xkcd`.`fct_comic_metrics_daily`
    where comic_key is not null
),

parent as (
    select comic_key as to_field
    from `jet100-482301`.`xkcd`.`dim_comic`
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null



      
    ) dbt_internal_test