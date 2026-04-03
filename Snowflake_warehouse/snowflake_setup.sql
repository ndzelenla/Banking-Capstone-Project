-- snowflake/setup.sql
-- Snowflake Database Setup for Bank Pipeline

-- Create database and schemas
CREATE DATABASE IF NOT EXISTS BANK_DATA;
CREATE SCHEMA IF NOT EXISTS BANK_DATA.RAW;
CREATE SCHEMA IF NOT EXISTS BANK_DATA.STAGING;
CREATE SCHEMA IF NOT EXISTS BANK_DATA.MART;
CREATE SCHEMA IF NOT EXISTS BANK_DATA.REPORTS;
CREATE SCHEMA IF NOT EXISTS BANK_DATA.OPS;

-- Create warehouses
CREATE WAREHOUSE IF NOT EXISTS STREAMING_WH
    WAREHOUSE_SIZE = 'MEDIUM'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = FALSE
    COMMENT = 'Warehouse for streaming ingestion';

CREATE WAREHOUSE IF NOT EXISTS TRANSFORM_WH
    WAREHOUSE_SIZE = 'LARGE'
    AUTO_SUSPEND = 120
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = FALSE
    COMMENT = 'Warehouse for dbt transformations';

CREATE WAREHOUSE IF NOT EXISTS REPORTING_WH
    WAREHOUSE_SIZE = 'MEDIUM'
    AUTO_SUSPEND = 300
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = FALSE
    COMMENT = 'Warehouse for reporting queries';

-- Staging table for transactions
CREATE OR REPLACE TABLE BANK_DATA.STAGING.STG_TRANSACTIONS (
    transaction_id VARCHAR(36) NOT NULL,
    bank_id VARCHAR(10) NOT NULL,
    account_from VARCHAR(20),
    account_to VARCHAR(20),
    transaction_type VARCHAR(20) NOT NULL,
    amount_usd FLOAT NOT NULL,
    event_time TIMESTAMP_NTZ NOT NULL,
    branch_code VARCHAR(10),
    risk_flag BOOLEAN,
    risk_level VARCHAR(10),
    processing_time TIMESTAMP_NTZ,
    event_date DATE,
    latency_seconds INT,
    -- Additional fields
    original_currency VARCHAR(3),
    original_amount FLOAT,
    customer_id VARCHAR(20),
    merchant VARCHAR(100),
    location VARCHAR(100),
    ip_address VARCHAR(15),
    fraud_score FLOAT
) 
COMMENT = 'Staging table for validated and enriched transactions';

-- Add clustering
ALTER TABLE BANK_DATA.STAGING.STG_TRANSACTIONS 
    CLUSTER BY (bank_id, event_date);

-- Create stream for CDC
CREATE STREAM IF NOT EXISTS BANK_DATA.STAGING.TRANSACTIONS_STREAM 
    ON TABLE BANK_DATA.STAGING.STG_TRANSACTIONS;

-- Raw DLQ table
CREATE OR REPLACE TABLE BANK_DATA.RAW.DLQ_REJECTED (
    transaction_id VARCHAR(36),
    bank_id VARCHAR(10),
    rejection_reason VARCHAR(100),
    original_data VARIANT,
    rejection_timestamp TIMESTAMP_NTZ,
    kafka_partition INT,
    kafka_offset BIGINT
)
COMMENT = 'Dead Letter Queue for rejected transactions';

-- Operational metrics table
CREATE OR REPLACE TABLE BANK_DATA.OPS.STREAMING_METRICS (
    metric_id VARCHAR(36),
    metric_name VARCHAR(50),
    metric_value FLOAT,
    metric_timestamp TIMESTAMP_NTZ,
    batch_id INT,
    source_system VARCHAR(50)
);

-- Validation results table
CREATE OR REPLACE TABLE BANK_DATA.OPS.VALIDATION_RESULTS (
    validation_id VARCHAR(36),
    table_name VARCHAR(100),
    validation_date DATE,
    validation_timestamp TIMESTAMP_NTZ,
    success BOOLEAN,
    success_rate FLOAT,
    expectations_evaluated INT,
    expectations_successful INT,
    results_json VARIANT
);

-- Test results table
CREATE OR REPLACE TABLE BANK_DATA.OPS.TEST_RESULTS (
    test_run_id VARCHAR(36),
    timestamp TIMESTAMP_NTZ,
    scenario VARCHAR(50),
    result VARIANT,
    success BOOLEAN,
    duration_seconds INT
);

-- Set up permissions
GRANT USAGE ON DATABASE BANK_DATA TO ROLE ANALYST_ROLE;
GRANT USAGE ON ALL SCHEMAS IN DATABASE BANK_DATA TO ROLE ANALYST_ROLE;
GRANT SELECT ON ALL TABLES IN SCHEMA BANK_DATA.MART TO ROLE ANALYST_ROLE;
GRANT SELECT ON ALL TABLES IN SCHEMA BANK_DATA.REPORTS TO ROLE ANALYST_ROLE;

-- Create tasks for automated maintenance
CREATE TASK IF NOT EXISTS BANK_DATA.OPS.CLEANUP_STAGING
    WAREHOUSE = TRANSFORM_WH
    SCHEDULE = '1440 MINUTE'
AS
    DELETE FROM BANK_DATA.STAGING.STG_TRANSACTIONS
    WHERE event_date < DATEADD(day, -7, CURRENT_DATE());

CREATE TASK IF NOT EXISTS BANK_DATA.OPS.CLEANUP_DLQ
    WAREHOUSE = TRANSFORM_WH
    SCHEDULE = '1440 MINUTE'
AS
    DELETE FROM BANK_DATA.RAW.DLQ_REJECTED
    WHERE rejection_timestamp < DATEADD(day, -30, CURRENT_DATE());

ALTER TASK BANK_DATA.OPS.CLEANUP_STAGING RESUME;
ALTER TASK BANK_DATA.OPS.CLEANUP_DLQ RESUME;