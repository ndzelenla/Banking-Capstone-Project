
  create or replace   view BANK_DATA.DEV_STAGING.stg_daily_aggregates
  
  
  
  
  as (
    -- Staging model for daily aggregates


SELECT
    aggregate_id,
    bank_id,
    date,
    total_transactions,
    total_volume,
    avg_transaction,
    unique_customers,
    fraud_count,
    timestamp,
    created_at
FROM BANK_DATA.DEV.DAILY_AGGREGATES
WHERE aggregate_id IS NOT NULL
  );

