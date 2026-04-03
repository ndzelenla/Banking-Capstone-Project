-- dashboard/queries.sql
-- SQL queries for Power BI dashboard panels

-- Panel 1: Transaction Volume Dashboard
CREATE OR REPLACE VIEW BANK_DATA.REPORTS.TRANSACTION_VOLUME AS
SELECT 
    bank_id,
    DATE_TRUNC('hour', event_time) as hour_bucket,
    COUNT(*) as transaction_count,
    SUM(amount_usd) as total_volume_usd,
    AVG(amount_usd) as avg_transaction_value,
    SUM(CASE WHEN risk_flag = TRUE THEN 1 ELSE 0 END) as fraud_count,
    AVG(latency_seconds) as avg_latency_seconds
FROM BANK_DATA.MART.TRANSACTIONS_FACT
WHERE event_time > DATEADD(day, -7, CURRENT_TIMESTAMP())
GROUP BY 1, 2;

-- Panel 2: Real-time Fraud Alerts
CREATE OR REPLACE VIEW BANK_DATA.REPORTS.FRAUD_ALERTS AS
SELECT 
    bank_id,
    risk_level,
    DATE_TRUNC('minute', event_time) as minute_bucket,
    COUNT(*) as fraud_count,
    SUM(amount_usd) as fraud_volume,
    AVG(fraud_score) as avg_fraud_score,
    COUNT(DISTINCT branch_code) as affected_branches
FROM BANK_DATA.MART.TRANSACTIONS_FACT
WHERE risk_flag = TRUE
  AND event_time > DATEADD(hour, -24, CURRENT_TIMESTAMP())
GROUP BY 1, 2, 3;

-- Panel 3: Daily Aggregates
CREATE OR REPLACE VIEW BANK_DATA.REPORTS.DAILY_AGGREGATES AS
SELECT 
    DATE(event_time) as date,
    bank_id,
    COUNT(*) as total_transactions,
    SUM(amount_usd) as total_volume_usd,
    SUM(CASE WHEN currency = 'USD' THEN amount_usd ELSE 0 END) as usd_volume,
    SUM(CASE WHEN risk_flag = TRUE THEN 1 ELSE 0 END) as fraud_cases,
    COUNT(DISTINCT customer_id) as unique_customers
FROM BANK_DATA.MART.TRANSACTIONS_FACT
WHERE event_time > DATEADD(day, -30, CURRENT_TIMESTAMP())
GROUP BY 1, 2;

-- Panel 4: Latency Monitor
CREATE OR REPLACE VIEW BANK_DATA.REPORTS.LATENCY_MONITOR AS
SELECT 
    DATE_TRUNC('minute', processing_time) as minute_bucket,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY latency_seconds) as p50_latency,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_seconds) as p95_latency,
    PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY latency_seconds) as p99_latency,
    AVG(latency_seconds) as avg_latency
FROM BANK_DATA.MART.TRANSACTIONS_FACT
WHERE processing_time > DATEADD(hour, -24, CURRENT_TIMESTAMP())
GROUP BY 1;

-- Panel 5: Data Quality Score
CREATE OR REPLACE VIEW BANK_DATA.REPORTS.QUALITY_SCORE AS
SELECT 
    DATE_TRUNC('hour', validation_timestamp) as hour_bucket,
    AVG(success_rate) as avg_quality_score,
    COUNT(*) as validation_count,
    SUM(CASE WHEN success_rate < 95 THEN 1 ELSE 0 END) as quality_alerts
FROM BANK_DATA.OPS.VALIDATION_RESULTS
WHERE validation_timestamp > DATEADD(day, -7, CURRENT_TIMESTAMP())
GROUP BY 1;

-- Combined Dashboard Summary
CREATE OR REPLACE VIEW BANK_DATA.REPORTS.DASHBOARD_SUMMARY AS
WITH 
last_hour AS (
    SELECT 
        COUNT(*) as transaction_count,
        SUM(CASE WHEN risk_flag = TRUE THEN 1 ELSE 0 END) as fraud_count,
        SUM(amount_usd) as total_volume,
        AVG(latency_seconds) as avg_latency
    FROM BANK_DATA.MART.TRANSACTIONS_FACT
    WHERE event_time > DATEADD(hour, -1, CURRENT_TIMESTAMP())
),
last_day AS (
    SELECT 
        COUNT(DISTINCT bank_id) as active_banks,
        COUNT(DISTINCT customer_id) as unique_customers
    FROM BANK_DATA.MART.TRANSACTIONS_FACT
    WHERE event_time > DATEADD(day, -1, CURRENT_TIMESTAMP())
),
quality AS (
    SELECT 
        AVG(success_rate) as quality_score
    FROM BANK_DATA.OPS.VALIDATION_RESULTS
    WHERE validation_timestamp > DATEADD(hour, -24, CURRENT_TIMESTAMP())
)
SELECT 
    lh.*,
    ld.*,
    q.quality_score,
    CURRENT_TIMESTAMP() as refresh_timestamp
FROM last_hour lh, last_day ld, quality q;