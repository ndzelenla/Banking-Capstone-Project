
    
    

select
    transaction_id as unique_field,
    count(*) as n_records

from BANK_DATA.DEV_MART.mrt_transactions_fact
where transaction_id is not null
group by transaction_id
having count(*) > 1


