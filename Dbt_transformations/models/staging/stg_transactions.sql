-- Staging model for transactions from Kafka
{{ config(
    materialized='view',
    schema='STAGING'
) }}

SELECT
    transaction_id,
    customer_id,
    account_id,
    branch_id,
    transaction_date,
    amount,
    transaction_type,
    description,
    status,
    is_fraud,
    fraud_score,
    created_at AS ingested_at
FROM {{ source('kafka_stream', 'STG_TRANSACTIONS') }}
WHERE transaction_id IS NOT NULL