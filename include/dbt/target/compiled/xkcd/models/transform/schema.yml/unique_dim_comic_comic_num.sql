
    
    

with dbt_test__target as (

  select comic_num as unique_field
  from `jet100-482301`.`xkcd`.`dim_comic`
  where comic_num is not null

)

select
    unique_field,
    count(*) as n_records

from dbt_test__target
group by unique_field
having count(*) > 1


