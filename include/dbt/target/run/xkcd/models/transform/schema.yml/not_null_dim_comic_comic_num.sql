select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select comic_num
from `jet100-482301`.`xkcd`.`dim_comic`
where comic_num is null



      
    ) dbt_internal_test