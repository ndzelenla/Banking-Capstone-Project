-- Staging model for fraud alerts


SELECT
    alert_id,
    transaction_id,
    bank_id,
    amount,
    fraud_score,
    alert_time,
    status,
    created_at
FROM BANK_DATA.DEV.FRAUD_ALERTS
WHERE transaction_id IS NOT NULL