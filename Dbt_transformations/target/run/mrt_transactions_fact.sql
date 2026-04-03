
  
    



create or replace transient  table BANK_DATA.DEV_MART.mrt_transactions_fact
    
    
    
    as (-- Fact table for transactions with enriched data


SELECT
    -- Cast transaction_id as VARCHAR to handle UUIDs
    CAST(t.transaction_id AS VARCHAR(100)) AS transaction_id,
    CAST(t.customer_id AS VARCHAR(50)) AS customer_id,
    CAST(t.account_id AS VARCHAR(50)) AS account_id,
    CAST(t.branch_id AS VARCHAR(50)) AS branch_id,
    t.transaction_date,
    CAST(t.amount AS DECIMAL(15,2)) AS amount,
    CAST(t.transaction_type AS VARCHAR(50)) AS transaction_type,
    CAST(t.description AS VARCHAR(500)) AS description,
    CAST(t.status AS VARCHAR(20)) AS status,
    t.is_fraud,
    t.fraud_score,
    t.ingested_at,
    
    -- Fraud alert information with proper casting
    CAST(f.alert_id AS INTEGER) AS alert_id,
    f.alert_time,
    CAST(f.status AS VARCHAR(20)) AS alert_status,
    
    -- Value categorization
    CASE 
        WHEN CAST(t.amount AS DECIMAL(15,2)) >= 10000 THEN 'HIGH_VALUE'
        WHEN CAST(t.amount AS DECIMAL(15,2)) >= 1000 THEN 'MEDIUM_VALUE'
        ELSE 'LOW_VALUE'
    END AS value_category
    
FROM BANK_DATA.DEV_STAGING.stg_transactions t
LEFT JOIN BANK_DATA.DEV_STAGING.stg_fraud_alerts f 
    ON CAST(t.transaction_id AS VARCHAR(100)) = CAST(f.transaction_id AS VARCHAR(100))
WHERE t.transaction_date IS NOT NULL
    )
;




  