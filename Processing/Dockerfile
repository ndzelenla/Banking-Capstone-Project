FROM apache/spark-py:latest

USER root

# Install Python dependencies
RUN pip install pyspark python-dotenv confluent-kafka

# Set working directory
WORKDIR /app

# Copy your script and environment file
COPY spark_kafka_streaming.py .
COPY .env .

# Run the script with spark-submit
CMD ["spark-submit", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0", "spark_kafka_streaming.py"]
