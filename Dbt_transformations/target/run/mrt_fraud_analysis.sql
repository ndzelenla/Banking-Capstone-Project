
  create or replace   view BANK_DATA.DEV_MART.mrt_fraud_analysis
  
  
  
  
  as (
    -- Fraud analysis view


WITH fraud_transactions AS (
    SELECT
        t.transaction_id,
        t.customer_id,
        t.amount,
        t.transaction_type,
        t.transaction_date,
        t.fraud_score,
        f.alert_time,
        f.status AS alert_status,
        f.alert_id,
        f.bank_id
    FROM BANK_DATA.DEV_STAGING.stg_transactions t
    INNER JOIN BANK_DATA.DEV_STAGING.stg_fraud_alerts f ON t.transaction_id = f.transaction_id
    WHERE t.is_fraud = TRUE OR t.fraud_score > 50
),
fraud_patterns AS (
    SELECT
        customer_id,
        bank_id,
        COUNT(*) AS fraud_attempts,
        AVG(fraud_score) AS avg_fraud_score,
        SUM(amount) AS total_fraud_amount,
        MIN(transaction_date) AS first_fraud_date,
        MAX(transaction_date) AS last_fraud_date
    FROM fraud_transactions
    GROUP BY customer_id, bank_id
    HAVING COUNT(*) > 1
)
SELECT
    fp.*,
    CASE 
        WHEN fp.fraud_attempts >= 5 THEN 'HIGH_RISK'
        WHEN fp.fraud_attempts >= 2 THEN 'MEDIUM_RISK'
        ELSE 'LOW_RISK'
    END AS customer_risk_level
FROM fraud_patterns fp
ORDER BY fp.fraud_attempts DESC
  );

