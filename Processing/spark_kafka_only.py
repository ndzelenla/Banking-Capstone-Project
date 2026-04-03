#!/usr/bin/env python
"""
PySpark Streaming Processor - Kafka Only (No Snowflake)
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

def create_spark_session():
    """Create Spark session with only Kafka packages"""
    
    spark = SparkSession.builder \
        .appName("KafkaStreamingProcessor") \
        .master("local[*]") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.streaming.checkpointLocation", "C:/tmp/checkpoints") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    
    print("✓ Spark session created (Kafka only)")
    return spark

def main():
    print("=" * 60)
    print("PySpark Kafka Streaming Processor")
    print("=" * 60)
    
    kafka_bootstrap = "pkc-56d1g.eastus.azure.confluent.cloud:9092"
    kafka_topic = "banking.transactions"
    
    print(f"Kafka Bootstrap: {kafka_bootstrap}")
    print(f"Topic: {kafka_topic}")
    print("=" * 60)
    
    try:
        spark = create_spark_session()
        
        # Create Kafka stream
        df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_bootstrap) \
            .option("subscribe", kafka_topic) \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()
        
        # Process messages
        processed = df.select(
            col("key").cast("string").alias("key"),
            col("value").cast("string").alias("value"),
            col("timestamp").alias("timestamp")
        )
        
        # Write to console
        query = processed.writeStream \
            .outputMode("append") \
            .format("console") \
            .trigger(processingTime="10 seconds") \
            .start()
        
        print("✓ Streaming started. Waiting for Kafka messages...")
        print("Press Ctrl+C to stop")
        
        query.awaitTermination()
        
    except KeyboardInterrupt:
        print("\nStreaming stopped by user")
    except Exception as e:
        print(f"Error: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()
