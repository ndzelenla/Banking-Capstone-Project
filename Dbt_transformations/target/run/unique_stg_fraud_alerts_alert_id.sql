
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    alert_id as unique_field,
    count(*) as n_records

from BANK_DATA.DEV_STAGING.stg_fraud_alerts
where alert_id is not null
group by alert_id
having count(*) > 1



  
  
      
    ) dbt_internal_test