-- Staging model for transactions from Kafka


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
FROM BANK_DATA.DEV.STG_TRANSACTIONS
WHERE transaction_id IS NOT NULL