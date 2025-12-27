select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      





with validation_errors as (

    select
        comic_key, date_key
    from `jet100-482301`.`xkcd`.`fct_comic_metrics_daily`
    group by comic_key, date_key
    having count(*) > 1

)

select *
from validation_errors



      
    ) dbt_internal_test