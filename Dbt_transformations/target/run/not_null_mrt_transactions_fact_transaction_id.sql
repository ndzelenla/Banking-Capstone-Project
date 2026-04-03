
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select transaction_id
from BANK_DATA.DEV_MART.mrt_transactions_fact
where transaction_id is null



  
  
      
    ) dbt_internal_test