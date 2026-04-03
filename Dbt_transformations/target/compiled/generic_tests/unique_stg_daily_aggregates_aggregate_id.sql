
    
    

select
    aggregate_id as unique_field,
    count(*) as n_records

from BANK_DATA.DEV_STAGING.stg_daily_aggregates
where aggregate_id is not null
group by aggregate_id
having count(*) > 1


