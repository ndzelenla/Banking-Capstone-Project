
  
    



create or replace transient  table BANK_DATA.DEV_MART.mrt_bank_performance
    
    
    
    as (-- Bank performance summary


SELECT
    a.bank_id,
    a.date,
    a.total_transactions,
    a.total_volume,
    a.avg_transaction,
    a.unique_customers,
    a.fraud_count,
    ROUND(a.fraud_count * 100.0 / NULLIF(a.total_transactions, 0), 2) AS fraud_rate_pct,
    ROUND(a.total_volume / NULLIF(a.total_transactions, 0), 2) AS avg_transaction_value,
    -- Alert resolution metrics
    COUNT(DISTINCT f.alert_id) AS total_alerts,
    COUNT(DISTINCT CASE WHEN f.status = 'RESOLVED' THEN f.alert_id END) AS resolved_alerts,
    ROUND(COUNT(DISTINCT CASE WHEN f.status = 'RESOLVED' THEN f.alert_id END) * 100.0 / 
          NULLIF(COUNT(DISTINCT f.alert_id), 0), 2) AS resolution_rate_pct
FROM BANK_DATA.DEV_STAGING.stg_daily_aggregates a
LEFT JOIN BANK_DATA.DEV_STAGING.stg_fraud_alerts f ON a.bank_id = f.bank_id 
    AND DATE(f.alert_time) = a.date
WHERE a.date >= DATEADD(day, -30, CURRENT_DATE())
GROUP BY a.bank_id, a.date, a.total_transactions, a.total_volume, 
         a.avg_transaction, a.unique_customers, a.fraud_count
ORDER BY a.date DESC, a.bank_id
    )
;




  