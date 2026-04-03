#!/usr/bin/env python
"""
PySpark Streaming Processor for Banking Transactions
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Set environment variables
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

def create_spark_session():
    """Create Spark session with required packages - Using correct versions"""
    
    spark = SparkSession.builder \
        .appName("BankingTransactionProcessor") \
        .master("local[*]") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "net.snowflake:spark-snowflake_2.12:2.11.0,"
                "net.snowflake:snowflake-jdbc:3.13.33") \
        .config("spark.sql.streaming.checkpointLocation", "C:/tmp/checkpoints") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "2g") \
        .getOrCreate()
    
    print("✓ Spark session created successfully")
    return spark

def create_kafka_stream(spark, kafka_bootstrap, topic):
    """Create Kafka streaming DataFrame"""
    
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap) \
        .option("subscribe", topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    return df

def process_transactions(df, batch_id):
    """Process each batch of transactions"""
    print(f"Processing batch {batch_id}")
    
    # Parse JSON messages
    schema = StructType([
        StructField("transaction_id", StringType()),
        StructField("account_id", StringType()),
        StructField("amount", DoubleType()),
        StructField("transaction_type", StringType()),
        StructField("timestamp", TimestampType()),
        StructField("merchant", StringType()),
        StructField("location", StringType()),
        StructField("status", StringType())
    ])
    
    transactions = df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")
    
    # Filter out nulls
    transactions = transactions.filter(col("transaction_id").isNotNull())
    
    count = transactions.count()
    print(f"Batch {batch_id}: {count} transactions processed")
    
    if count > 0:
        transactions.show(5)
    
    return transactions

def main():
    print("=" * 60)
    print("PySpark Streaming Processor")
    print("=" * 60)
    
    kafka_bootstrap = "pkc-56d1g.eastus.azure.confluent.cloud:9092"
    kafka_topic = "banking.transactions"
    
    print(f"Kafka Bootstrap: {kafka_bootstrap}")
    print(f"Topic: {kafka_topic}")
    print("=" * 60)
    
    try:
        spark = create_spark_session()
        print("✓ Spark session created")
        
        # Test with rate source first
        print("Testing with rate source...")
        test_df = spark.readStream \
            .format("rate") \
            .option("rowsPerSecond", 1) \
            .load()
        
        test_query = test_df.writeStream \
            .outputMode("append") \
            .format("console") \
            .trigger(processingTime="5 seconds") \
            .start()
        
        print("✓ Test stream running. Waiting 10 seconds...")
        test_query.awaitTermination(10)
        test_query.stop()
        print("✓ Test completed")
        
    except Exception as e:
        print(f"Error: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()
