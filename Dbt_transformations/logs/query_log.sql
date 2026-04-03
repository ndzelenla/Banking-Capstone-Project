-- created_at: 2026-04-01T18:40:21.569949600+00:00
-- finished_at: 2026-04-01T18:40:21.654332300+00:00
-- elapsed: 84ms
-- outcome: success
-- dialect: snowflake
-- node_id: not available
-- query_id: 01c36c60-0308-c3d4-0005-5dd6001312de
-- desc: Get table schema
describe table "BANK_DATA"."DEV_MART"."MRT_TRANSACTIONS_FACT";
-- created_at: 2026-04-01T18:40:21.670104700+00:00
-- finished_at: 2026-04-01T18:40:21.777292600+00:00
-- elapsed: 107ms
-- outcome: success
-- dialect: snowflake
-- node_id: not available
-- query_id: 01c36c60-0308-c75b-0005-5dd6001304da
-- desc: Get table schema
describe table "BANK_DATA"."DEV_STAGING"."STG_DAILY_AGGREGATES";
-- created_at: 2026-04-01T18:40:21.777829900+00:00
-- finished_at: 2026-04-01T18:40:21.866609200+00:00
-- elapsed: 88ms
-- outcome: success
-- dialect: snowflake
-- node_id: not available
-- query_id: 01c36c60-0308-c6de-0005-5dd60013218a
-- desc: Get table schema
describe table "BANK_DATA"."DEV_STAGING"."STG_FRAUD_ALERTS";
-- created_at: 2026-04-01T18:40:21.867040700+00:00
-- finished_at: 2026-04-01T18:40:21.931847900+00:00
-- elapsed: 64ms
-- outcome: success
-- dialect: snowflake
-- node_id: not available
-- query_id: 01c36c60-0308-c795-0005-5dd6001330f2
-- desc: Get table schema
describe table "BANK_DATA"."DEV_STAGING"."STG_TRANSACTIONS";
-- created_at: 2026-04-01T18:40:22.816341600+00:00
-- finished_at: 2026-04-01T18:40:23.124469400+00:00
-- elapsed: 308ms
-- outcome: success
-- dialect: snowflake
-- node_id: test.bank_transactions.not_null_stg_daily_aggregates_aggregate_id.0a0258c875
-- query_id: 01c36c60-0308-c75b-0005-5dd6001304e2
-- desc: execute adapter call
select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select aggregate_id
from BANK_DATA.DEV_STAGING.stg_daily_aggregates
where aggregate_id is null



  
  
      
    ) dbt_internal_test
/* {"app": "dbt", "dbt_version": "2.0.0", "node_id": "test.bank_transactions.not_null_stg_daily_aggregates_aggregate_id.0a0258c875", "profile_name": "bank_transactions", "target_name": "dev"} */;
-- created_at: 2026-04-01T18:40:23.036901+00:00
-- finished_at: 2026-04-01T18:40:23.247247100+00:00
-- elapsed: 210ms
-- outcome: success
-- dialect: snowflake
-- node_id: test.bank_transactions.not_null_mrt_transactions_fact_transaction_id.d2ab39365a
-- query_id: 01c36c60-0308-c3d4-0005-5dd6001312e6
-- desc: execute adapter call
select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select transaction_id
from BANK_DATA.DEV_MART.mrt_transactions_fact
where transaction_id is null



  
  
      
    ) dbt_internal_test
/* {"app": "dbt", "dbt_version": "2.0.0", "node_id": "test.bank_transactions.not_null_mrt_transactions_fact_transaction_id.d2ab39365a", "profile_name": "bank_transactions", "target_name": "dev"} */;
-- created_at: 2026-04-01T18:40:23.517451200+00:00
-- finished_at: 2026-04-01T18:40:23.669091600+00:00
-- elapsed: 151ms
-- outcome: success
-- dialect: snowflake
-- node_id: test.bank_transactions.not_null_stg_transactions_transaction_id.1d00a8e2e4
-- query_id: 01c36c60-0308-c3d4-0005-5dd6001312ee
-- desc: execute adapter call
select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select transaction_id
from BANK_DATA.DEV_STAGING.stg_transactions
where transaction_id is null



  
  
      
    ) dbt_internal_test
/* {"app": "dbt", "dbt_version": "2.0.0", "node_id": "test.bank_transactions.not_null_stg_transactions_transaction_id.1d00a8e2e4", "profile_name": "bank_transactions", "target_name": "dev"} */;
-- created_at: 2026-04-01T18:40:23.829765200+00:00
-- finished_at: 2026-04-01T18:40:23.998456200+00:00
-- elapsed: 168ms
-- outcome: success
-- dialect: snowflake
-- node_id: test.bank_transactions.not_null_stg_fraud_alerts_alert_id.d3eab05de4
-- query_id: 01c36c60-0308-c6de-0005-5dd600132196
-- desc: execute adapter call
select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select alert_id
from BANK_DATA.DEV_STAGING.stg_fraud_alerts
where alert_id is null



  
  
      
    ) dbt_internal_test
/* {"app": "dbt", "dbt_version": "2.0.0", "node_id": "test.bank_transactions.not_null_stg_fraud_alerts_alert_id.d3eab05de4", "profile_name": "bank_transactions", "target_name": "dev"} */;
-- created_at: 2026-04-01T18:40:24.108280800+00:00
-- finished_at: 2026-04-01T18:40:24.254111700+00:00
-- elapsed: 145ms
-- outcome: success
-- dialect: snowflake
-- node_id: test.bank_transactions.unique_mrt_transactions_fact_transaction_id.805e61a8aa
-- query_id: 01c36c60-0308-c3d4-0005-5dd6001312f6
-- desc: execute adapter call
select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    transaction_id as unique_field,
    count(*) as n_records

from BANK_DATA.DEV_MART.mrt_transactions_fact
where transaction_id is not null
group by transaction_id
having count(*) > 1



  
  
      
    ) dbt_internal_test
/* {"app": "dbt", "dbt_version": "2.0.0", "node_id": "test.bank_transactions.unique_mrt_transactions_fact_transaction_id.805e61a8aa", "profile_name": "bank_transactions", "target_name": "dev"} */;
-- created_at: 2026-04-01T18:40:24.336704200+00:00
-- finished_at: 2026-04-01T18:40:24.516472800+00:00
-- elapsed: 179ms
-- outcome: success
-- dialect: snowflake
-- node_id: test.bank_transactions.unique_stg_daily_aggregates_aggregate_id.74ec15da0a
-- query_id: 01c36c60-0308-c3d4-0005-5dd6001312fa
-- desc: execute adapter call
select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    aggregate_id as unique_field,
    count(*) as n_records

from BANK_DATA.DEV_STAGING.stg_daily_aggregates
where aggregate_id is not null
group by aggregate_id
having count(*) > 1



  
  
      
    ) dbt_internal_test
/* {"app": "dbt", "dbt_version": "2.0.0", "node_id": "test.bank_transactions.unique_stg_daily_aggregates_aggregate_id.74ec15da0a", "profile_name": "bank_transactions", "target_name": "dev"} */;
-- created_at: 2026-04-01T18:40:24.604759400+00:00
-- finished_at: 2026-04-01T18:40:24.782924+00:00
-- elapsed: 178ms
-- outcome: success
-- dialect: snowflake
-- node_id: test.bank_transactions.unique_stg_transactions_transaction_id.ee9a78a396
-- query_id: 01c36c60-0308-c795-0005-5dd600133102
-- desc: execute adapter call
select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    transaction_id as unique_field,
    count(*) as n_records

from BANK_DATA.DEV_STAGING.stg_transactions
where transaction_id is not null
group by transaction_id
having count(*) > 1



  
  
      
    ) dbt_internal_test
/* {"app": "dbt", "dbt_version": "2.0.0", "node_id": "test.bank_transactions.unique_stg_transactions_transaction_id.ee9a78a396", "profile_name": "bank_transactions", "target_name": "dev"} */;
-- created_at: 2026-04-01T18:40:24.819605100+00:00
-- finished_at: 2026-04-01T18:40:25.149093400+00:00
-- elapsed: 329ms
-- outcome: success
-- dialect: snowflake
-- node_id: test.bank_transactions.unique_stg_fraud_alerts_alert_id.e84886bf88
-- query_id: 01c36c60-0308-c795-0005-5dd60013310a
-- desc: execute adapter call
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
/* {"app": "dbt", "dbt_version": "2.0.0", "node_id": "test.bank_transactions.unique_stg_fraud_alerts_alert_id.e84886bf88", "profile_name": "bank_transactions", "target_name": "dev"} */;
-- created_at: 2026-04-01T18:40:25.175648200+00:00
-- finished_at: 2026-04-01T18:40:25.371931800+00:00
-- elapsed: 196ms
-- outcome: success
-- dialect: snowflake
-- node_id: test.bank_transactions.not_null_stg_transactions_amount.3629b5421e
-- query_id: 01c36c60-0308-c75b-0005-5dd6001304ee
-- desc: execute adapter call
select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select amount
from BANK_DATA.DEV_STAGING.stg_transactions
where amount is null



  
  
      
    ) dbt_internal_test
/* {"app": "dbt", "dbt_version": "2.0.0", "node_id": "test.bank_transactions.not_null_stg_transactions_amount.3629b5421e", "profile_name": "bank_transactions", "target_name": "dev"} */;
