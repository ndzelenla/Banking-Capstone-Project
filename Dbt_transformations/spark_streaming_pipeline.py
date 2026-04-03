#!/usr/bin/env python
"""
Spark Structured Streaming Pipeline for Banking Transactions
Configured to work with existing dBT models
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

print("=" * 80)
print("Banking Transactions Streaming Pipeline - dBT Integration")
print("=" * 80)

# Get credentials
api_key = os.environ.get("CONFLUENT_API_KEY")
api_secret = os.environ.get("CONFLUENT_API_SECRET")

if not api_key or not api_secret:
    print("ERROR: Credentials not found!")
    sys.exit(1)

print("? Credentials loaded")

# Create Spark session
spark = SparkSession.builder \
    .appName("BankTransactionStream") \
    .master("local[*]") \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoints") \
    .config("spark.jars.packages", 
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("? Spark session created")

# Define the transaction schema (matches your dBT expectations)
TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("bank_id", StringType(), True),
    StructField("account_from", StringType(), True),
    StructField("account_to", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("branch_code", StringType(), True),
    StructField("status", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("location", StringType(), True)
])

# Exchange rates (from your dBT transformations)
EXCHANGE_RATES = {
    "USD": 1.0,
    "EUR": 1.08,
    "GBP": 1.27,
    "JPY": 0.0067,
    "CAD": 0.74,
    "CHF": 1.12,
    "AUD": 0.66
}

# Risk branches (from your dBT models)
RISK_BRANCHES = ["BR001", "BR099", "BR777", "BR888"]

print("\n" + "=" * 80)
print("Starting Kafka Stream Processing")
print("=" * 80)

# Read from Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "pkc-56d1g.eastus.azure.confluent.cloud:9092") \
    .option("subscribe", "bank-transactions") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .option("kafka.security.protocol", "SASL_SSL") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option("kafka.sasl.jaas.config", 
            f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{api_key}" password="{api_secret}";') \
    .load()

print("? Connected to Kafka topic: bank-transactions")

# Parse JSON messages
parsed_df = kafka_df \
    .select(from_json(col("value").cast("string"), TRANSACTION_SCHEMA).alias("data")) \
    .select("data.*") \
    .withColumn("kafka_received_time", current_timestamp()) \
    .withColumn("kafka_partition", col("partition")) \
    .withColumn("kafka_offset", col("offset"))

print("? JSON parsing configured")

# Step 1: Validate records (matches dBT validation)
validated_df = parsed_df.filter(
    col("transaction_id").isNotNull() &
    col("bank_id").isNotNull() &
    col("amount").isNotNull() & 
    (col("amount") > 0) &
    col("transaction_type").isNotNull()
)

# Step 2: Enrich records for dBT staging
def convert_to_usd(amount, currency):
    rate = EXCHANGE_RATES.get(currency, 1.0)
    return amount * rate

convert_to_usd_udf = udf(convert_to_usd, DoubleType())

enriched_df = validated_df \
    .withColumn("event_time", 
                when(col("timestamp").isNotNull(), to_timestamp(col("timestamp")))
                .otherwise(current_timestamp())) \
    .withColumn("event_date", to_date(col("event_time"))) \
    .withColumn("event_hour", hour(col("event_time"))) \
    .withColumn("event_minute", minute(col("event_time"))) \
    .withColumn("event_day", dayofmonth(col("event_time"))) \
    .withColumn("event_month", month(col("event_time"))) \
    .withColumn("event_year", year(col("event_time"))) \
    .withColumn("amount_usd", convert_to_usd_udf(col("amount"), col("currency"))) \
    .withColumn("risk_flag", 
                when((col("amount_usd") > 50000) | (col("branch_code").isin(RISK_BRANCHES)), True)
                .otherwise(False)) \
    .withColumn("amount_category",
                when(col("amount_usd") < 1000, "small")
                .when(col("amount_usd") < 10000, "medium")
                .when(col("amount_usd") < 50000, "high")
                .otherwise("very_high")) \
    .withColumn("processing_time", current_timestamp())

print("? Enrichment rules applied")

# Step 3: Window aggregations for daily summaries
daily_aggregates = enriched_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        col("bank_id"),
        col("transaction_type"),
        col("event_date")
    ) \
    .agg(
        sum("amount_usd").alias("total_amount_usd"),
        count("transaction_id").alias("transaction_count"),
        avg("amount_usd").alias("avg_amount_usd"),
        max("amount_usd").alias("max_amount_usd"),
        min("amount_usd").alias("min_amount_usd"),
        sum(when(col("risk_flag") == True, 1).otherwise(0)).alias("high_risk_count")
    ) \
    .withColumn("processing_time", current_timestamp())

print("? Daily aggregations configured")

# Step 4: Fraud alerts detection
fraud_alerts = enriched_df \
    .filter(
        (col("amount_usd") > 50000) |
        (col("branch_code").isin(RISK_BRANCHES)) |
        (col("transaction_type") == "international_transfer")
    ) \
    .select(
        col("transaction_id"),
        col("bank_id"),
        col("amount_usd"),
        col("currency"),
        col("transaction_type"),
        col("branch_code"),
        col("event_time"),
        col("risk_flag"),
        lit("pending").alias("alert_status"),
        col("processing_time").alias("alert_timestamp")
    ) \
    .withColumn("alert_type",
                when(col("amount_usd") > 50000, "HIGH_VALUE")
                .when(col("branch_code").isin(RISK_BRANCHES), "RISK_BRANCH")
                .otherwise("SUSPICIOUS"))

print("? Fraud alerts detection configured")

# Step 5: Write outputs for dBT
print("\n" + "=" * 80)
print("Starting Output Streams for dBT")
print("=" * 80)

# Output 1: STG_TRANSACTIONS - For dBT staging model
stg_transactions_query = enriched_df \
    .select(
        col("transaction_id"),
        col("bank_id"),
        col("account_from"),
        col("account_to"),
        col("transaction_type"),
        col("amount"),
        col("currency"),
        col("amount_usd"),
        col("event_time").alias("timestamp"),
        col("branch_code"),
        col("status"),
        col("risk_flag"),
        col("amount_category"),
        col("processing_time")
    ) \
    .writeStream \
    .format("parquet") \
    .option("path", "/tmp/dbt_data/stg_transactions") \
    .option("checkpointLocation", "/tmp/checkpoints/stg_transactions") \
    .partitionBy("bank_id") \
    .trigger(processingTime="10 seconds") \
    .start()

print("? STG_TRANSACTIONS stream started -> /tmp/dbt_data/stg_transactions")

# Output 2: DAILY_AGGREGATES - For dBT daily summary
daily_aggregates_query = daily_aggregates \
    .writeStream \
    .format("parquet") \
    .option("path", "/tmp/dbt_data/daily_aggregates") \
    .option("checkpointLocation", "/tmp/checkpoints/daily_aggregates") \
    .partitionBy("bank_id") \
    .trigger(processingTime="30 seconds") \
    .start()

print("? DAILY_AGGREGATES stream started -> /tmp/dbt_data/daily_aggregates")

# Output 3: FRAUD_ALERTS - For dBT fraud analysis
fraud_alerts_query = fraud_alerts \
    .writeStream \
    .format("parquet") \
    .option("path", "/tmp/dbt_data/fraud_alerts") \
    .option("checkpointLocation", "/tmp/checkpoints/fraud_alerts") \
    .partitionBy("bank_id") \
    .trigger(processingTime="15 seconds") \
    .start()

print("? FRAUD_ALERTS stream started -> /tmp/dbt_data/fraud_alerts")

# Output 4: Console for debugging
console_query = enriched_df \
    .select(
        "transaction_id",
        "bank_id",
        "transaction_type",
        "amount_usd",
        "risk_flag",
        "event_time",
        "processing_time"
    ) \
    .limit(10) \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .trigger(processingTime="10 seconds") \
    .option("truncate", "false") \
    .start()

print("? Console output stream started (for debugging)")

print("\n" + "=" * 80)
print("??? ALL STREAMS ACTIVE ???")
print("Processing transactions from Kafka...")
print("Output locations for dBT:")
print("  - STG_TRANSACTIONS: /tmp/dbt_data/stg_transactions/")
print("  - DAILY_AGGREGATES: /tmp/dbt_data/daily_aggregates/")
print("  - FRAUD_ALERTS: /tmp/dbt_data/fraud_alerts/")
print("\nPress Ctrl+C to stop")
print("=" * 80)

# Keep all streams running
spark.streams.awaitAnyTermination()
