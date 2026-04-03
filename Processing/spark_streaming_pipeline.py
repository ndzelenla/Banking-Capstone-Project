#!/usr/bin/env python
"""
Spark Structured Streaming Pipeline for Banking Transactions
Validates, enriches, and prepares data for dBT transformations
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

print("=" * 80)
print("Banking Transactions Streaming Pipeline - Day 3")
print("=" * 80)

# Get credentials
api_key = os.environ.get("CONFLUENT_API_KEY")
api_secret = os.environ.get("CONFLUENT_API_SECRET")

if not api_key or not api_secret:
    print("ERROR: Credentials not found!")
    sys.exit(1)

print("Credentials loaded")

# Create Spark session
spark = SparkSession.builder \
    .appName("BankTransactionStream") \
    .master("local[*]") \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoints") \
    .config("spark.jars.packages", 
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("Spark session created")

# Define the transaction schema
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
    StructField("status", StringType(), True)
])

# Exchange rates
EXCHANGE_RATES = {
    "USD": 1.0,
    "EUR": 1.08,
    "GBP": 1.27,
    "JPY": 0.0067,
    "CAD": 0.74
}

# Branch risk flags
RISK_BRANCHES = ["BR001", "BR099", "BR777"]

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

print("Connected to Kafka topic: bank-transactions")

# Parse JSON messages
parsed_df = kafka_df \
    .select(from_json(col("value").cast("string"), TRANSACTION_SCHEMA).alias("data")) \
    .select("data.*") \
    .withColumn("kafka_received_time", current_timestamp())

print("JSON parsing configured")

# Step 1: Validate records
validated_df = parsed_df.filter(
    col("transaction_id").isNotNull() &
    col("bank_id").isNotNull() &
    col("amount").isNotNull() & 
    (col("amount") > 0) &
    col("transaction_type").isNotNull()
)

# Count invalid records
invalid_count = parsed_df.filter(
    col("transaction_id").isNull() |
    col("bank_id").isNull() |
    col("amount").isNull() | 
    (col("amount") <= 0) |
    col("transaction_type").isNull()
).select(count("*").alias("invalid_count"))

print("Validation rules configured")

# Step 2: Enrich records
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
    .withColumn("amount_usd", convert_to_usd_udf(col("amount"), col("currency"))) \
    .withColumn("risk_flag", 
                when((col("amount_usd") > 50000) | (col("branch_code").isin(RISK_BRANCHES)), True)
                .otherwise(False)) \
    .withColumn("amount_category",
                when(col("amount_usd") < 1000, "low")
                .when(col("amount_usd") < 10000, "medium")
                .when(col("amount_usd") < 50000, "high")
                .otherwise("very_high")) \
    .withColumn("processing_time", current_timestamp())

print("Enrichment rules applied")

# Step 3: Window aggregations (5-minute rolling totals)
windowed_aggregates = enriched_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("bank_id"),
        col("transaction_type")
    ) \
    .agg(
        sum("amount_usd").alias("total_amount_usd"),
        count("transaction_id").alias("transaction_count"),
        avg("amount_usd").alias("avg_amount_usd"),
        max("amount_usd").alias("max_amount_usd"),
        min("amount_usd").alias("min_amount_usd")
    ) \
    .withColumn("window_start", col("window.start")) \
    .withColumn("window_end", col("window.end")) \
    .drop("window")

print("Window aggregations configured")

# Step 4: Write curated data
print("\n" + "=" * 80)
print("Starting Output Streams")
print("=" * 80)

# Output 1: Curated transactions to Parquet
curated_query = enriched_df \
    .writeStream \
    .format("parquet") \
    .option("path", "/tmp/curated/transactions") \
    .option("checkpointLocation", "/tmp/checkpoints/transactions") \
    .partitionBy("bank_id", "event_date") \
    .trigger(processingTime="10 seconds") \
    .start()

print("Curated transactions stream started -> Parquet")

# Output 2: Aggregated summaries to Parquet
aggregate_query = windowed_aggregates \
    .writeStream \
    .format("parquet") \
    .option("path", "/tmp/curated/aggregates") \
    .option("checkpointLocation", "/tmp/checkpoints/aggregates") \
    .partitionBy("bank_id") \
    .trigger(processingTime="30 seconds") \
    .start()

print("Aggregated summaries stream started -> Parquet")

# Output 3: Console for debugging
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
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .trigger(processingTime="10 seconds") \
    .option("truncate", "false") \
    .start()

print("Console output stream started (for debugging)")

# Monitor invalid records
def write_invalid_to_file(df, epoch_id):
    if df.count() > 0:
        invalid_path = f"/tmp/invalid_records/invalid_{epoch_id}.json"
        df.write.mode("append").json(invalid_path)
        print(f"Invalid: {df.count()} records written to {invalid_path}")

invalid_query = invalid_count.writeStream \
    .foreachBatch(write_invalid_to_file) \
    .trigger(processingTime="30 seconds") \
    .start()

print("Invalid record monitoring started")

print("\n" + "=" * 80)
print("ALL STREAMS ACTIVE")
print("Processing transactions from Kafka...")
print("Output locations:")
print("  - Curated transactions: /tmp/curated/transactions/")
print("  - Aggregated summaries: /tmp/curated/aggregates/")
print("  - Invalid records: /tmp/invalid_records/")
print("\nPress Ctrl+C to stop")
print("=" * 80)

# Keep all streams running
spark.streams.awaitAnyTermination()
