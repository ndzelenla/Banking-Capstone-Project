
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select aggregate_id
from BANK_DATA.DEV_STAGING.stg_daily_aggregates
where aggregate_id is null



  
  
      
    ) dbt_internal_test