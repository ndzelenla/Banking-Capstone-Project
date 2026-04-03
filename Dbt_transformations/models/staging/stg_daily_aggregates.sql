-- Staging model for daily aggregates
{{ config(
    materialized='view',
    schema='STAGING'
) }}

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
FROM {{ source('kafka_stream', 'DAILY_AGGREGATES') }}
WHERE aggregate_id IS NOT NULL