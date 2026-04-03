-- Staging model for fraud alerts
{{ config(
    materialized='view',
    schema='STAGING'
) }}

SELECT
    alert_id,
    transaction_id,
    bank_id,
    amount,
    fraud_score,
    alert_time,
    status,
    created_at
FROM {{ source('kafka_stream', 'FRAUD_ALERTS') }}
WHERE transaction_id IS NOT NULL