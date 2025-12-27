select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select date_key
from `jet100-482301`.`xkcd`.`fct_comic_metrics_daily`
where date_key is null



      
    ) dbt_internal_test