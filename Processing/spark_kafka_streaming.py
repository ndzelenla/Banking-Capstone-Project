#!/usr/bin/env python
"""
PySpark Kafka Streaming - Banking Transactions Pipeline
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

print("=" * 70)
print("PySpark Kafka Streaming - Banking Transactions Pipeline")
print("=" * 70)

# Get credentials
api_key = os.environ.get("CONFLUENT_API_KEY")
api_secret = os.environ.get("CONFLUENT_API_SECRET")

print(f"✓ API Key loaded: {bool(api_key)}")
print(f"✓ API Secret loaded: {bool(api_secret)}")

if not api_key or not api_secret:
    print("❌ ERROR: Credentials not found!")
    sys.exit(1)

# Create Spark session
spark = SparkSession.builder \
    .appName("BankingTransactionsPipeline") \
    .master("local[*]") \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoints") \
    .config("spark.jars.packages", 
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("✓ Spark session created")

# Define schema for banking transactions (adjust based on your actual data)
transaction_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("account_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("status", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("location", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("transaction_type", StringType(), True)
])

# Read from Kafka - using the correct topic name
print(f"\nConnecting to Kafka topic: bank-transactions")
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

print("✓ Kafka stream connected")

# Parse the messages - FIXED: Convert timestamp correctly
parsed_df = kafka_df \
    .select(
        col("value").cast("string").alias("json_string"),
        col("timestamp").cast("long").alias("kafka_timestamp_ms"),  # Convert to milliseconds
        col("partition"),
        col("offset"),
        col("key").cast("string").alias("key")
    ) \
    .withColumn("processing_time", current_timestamp())

# Parse JSON
parsed_df = parsed_df \
    .withColumn("data", from_json(col("json_string"), transaction_schema)) \
    .select(
        col("data.*"),
        col("key"),
        col("kafka_timestamp_ms"),
        col("partition"),
        col("offset"),
        col("processing_time"),
        col("json_string").alias("raw_message")
    )

print("✓ JSON schema applied")

# Add derived columns for analytics - FIXED: Handle timestamp correctly
parsed_df = parsed_df \
    .withColumn("processing_date", to_date(col("processing_time"))) \
    .withColumn("kafka_timestamp", from_unixtime(col("kafka_timestamp_ms")/1000)) \
    .withColumn("transaction_hour", hour(col("kafka_timestamp"))) \
    .withColumn("amount_category", 
                when(col("amount") < 100, "small")
                .when(col("amount") < 1000, "medium")
                .otherwise("large"))

# For debugging, write to console first
console_query = parsed_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .trigger(processingTime="5 seconds") \
    .option("truncate", "false") \
    .start()

print("\n✓✓✓ STREAMING ACTIVE ✓✓✓")
print("Listening for messages on topic: bank-transactions")
print("Writing to console for debugging...")
print("Press Ctrl+C to stop\n")
print("-" * 70)

# Keep the stream running
console_query.awaitTermination()
