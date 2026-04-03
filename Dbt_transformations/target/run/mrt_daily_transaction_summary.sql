
  
    



create or replace transient  table BANK_DATA.DEV_MART.mrt_daily_transaction_summary
    
    
    
    as (-- Daily transaction summary


SELECT
    DATE(transaction_date) AS date,
    COUNT(DISTINCT transaction_id) AS total_transactions,
    COUNT(DISTINCT customer_id) AS unique_customers,
    COUNT(DISTINCT CASE WHEN is_fraud THEN transaction_id END) AS fraud_transactions,
    SUM(amount) AS total_volume,
    AVG(amount) AS avg_transaction_value,
    SUM(CASE WHEN is_fraud THEN amount ELSE 0 END) AS fraud_volume,
    MIN(transaction_date) AS first_transaction,
    MAX(transaction_date) AS last_transaction
FROM BANK_DATA.DEV_STAGING.stg_transactions
WHERE transaction_date >= DATEADD(day, -30, CURRENT_DATE())
GROUP BY DATE(transaction_date)
ORDER BY date DESC
    )
;




  