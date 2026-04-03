
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select amount
from BANK_DATA.DEV_STAGING.stg_transactions
where amount is null



  
  
      
    ) dbt_internal_test