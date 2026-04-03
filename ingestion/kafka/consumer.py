"""
Kafka Consumer that writes all data to Snowflake
"""

from confluent_kafka import Consumer, KafkaError
import snowflake.connector
import json
import sys
import os
from datetime import datetime

# Add current directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Try to import config
try:
    from confluent_config import get_confluent_config
    config = get_confluent_config()
    print("✓ Loaded configuration from confluent_config.py")
except:
    print("⚠ Could not load confluent_config.py, using manual input")
    bootstrap_servers = input("Bootstrap servers: ")
    api_key = input("API Key: ")
    api_secret = input("API Secret: ")
    
    class Config:
        pass
    config = Config()
    config.bootstrap_servers = bootstrap_servers
    config.api_key = api_key
    config.api_secret = api_secret
    config.security_protocol = 'SASL_SSL'
    config.sasl_mechanism = 'PLAIN'

# Snowflake configuration
SNOWFLAKE_CONFIG = {
    'account': 'COTQHRB-RB17604',
    'user': 'NSAMMYY',
    'password': 'Rewardsdenzel21',
    'warehouse': 'COMPUTE_WH',
    'database': 'BANK_DATA',
    'schema': 'DEV'
}

# Configure Kafka consumer
consumer_config = {
    'bootstrap.servers': config.bootstrap_servers,
    'security.protocol': getattr(config, 'security_protocol', 'SASL_SSL'),
    'sasl.mechanisms': getattr(config, 'sasl_mechanism', 'PLAIN'),
    'sasl.username': config.api_key,
    'sasl.password': config.api_secret,
    'group.id': 'snowflake-consumer-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,  # We'll commit manually after Snowflake insert
    'auto.commit.interval.ms': 5000
}

# Connect to Snowflake
print("Connecting to Snowflake...")
try:
    sf_conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    sf_cursor = sf_conn.cursor()
    print("✓ Connected to Snowflake")
except Exception as e:
    print(f"✗ Failed to connect to Snowflake: {e}")
    sys.exit(1)

# Create consumer
consumer = Consumer(consumer_config)

# Topics to consume
topics = ['bank-transactions', 'fraud-alerts', 'daily-aggregates']
consumer.subscribe(topics)

print("=" * 60)
print("Kafka to Snowflake Consumer Started")
print("=" * 60)
print(f"Kafka Broker: {config.bootstrap_servers}")
print(f"Snowflake: {SNOWFLAKE_CONFIG['database']}.{SNOWFLAKE_CONFIG['schema']}")
print(f"Subscribed to topics: {', '.join(topics)}")
print("=" * 60)

# Statistics
messages_processed = 0
errors = 0

try:
    while True:
        msg = consumer.poll(1.0)  # Timeout of 1 second
        
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"Error: {msg.error()}")
                errors += 1
                continue
        
        # Process message
        topic = msg.topic()
        key = msg.key().decode('utf-8') if msg.key() else 'None'
        value = json.loads(msg.value().decode('utf-8'))
        
        try:
            if topic == 'bank-transactions':
                # Insert transaction into Snowflake
                sql = """
                INSERT INTO STG_TRANSACTIONS (
                    transaction_id, customer_id, account_id, branch_id,
                    transaction_date, amount, transaction_type, description,
                    status, is_fraud, fraud_score, created_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """
                
                values = (
                    value.get('transaction_id'),
                    value.get('customer_id'),
                    value.get('account_id'),
                    value.get('branch_id'),
                    value.get('transaction_date'),
                    value.get('amount'),
                    value.get('transaction_type'),
                    value.get('description'),
                    value.get('status'),
                    value.get('is_fraud', False),
                    value.get('fraud_score', 0),
                    datetime.utcnow()
                )
                
                sf_cursor.execute(sql, values)
                messages_processed += 1
                
                # Print confirmation
                if messages_processed % 100 == 0:
                    print(f"✓ Processed {messages_processed} messages (Last: {topic} - {value.get('transaction_id')})")
                
            elif topic == 'fraud-alerts':
                # Insert fraud alerts into a separate table
                sql = """
                INSERT INTO FRAUD_ALERTS (
                    transaction_id, bank_id, amount, fraud_score,
                    alert_time, status
                ) VALUES (%s, %s, %s, %s, %s, %s)
                """
                
                values = (
                    value.get('transaction_id'),
                    key,
                    value.get('amount'),
                    value.get('fraud_score'),
                    datetime.utcnow(),
                    'PENDING'
                )
                
                sf_cursor.execute(sql, values)
                messages_processed += 1
                print(f"⚠ FRAUD ALERT: {value.get('transaction_id')} - Score: {value.get('fraud_score')}")
                
            elif topic == 'daily-aggregates':
                # Insert daily aggregates
                sql = """
                INSERT INTO DAILY_AGGREGATES (
                    aggregate_id, bank_id, date, total_transactions,
                    total_volume, avg_transaction, unique_customers,
                    fraud_count, timestamp
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """
                
                values = (
                    value.get('aggregate_id'),
                    key,
                    value.get('date'),
                    value.get('total_transactions'),
                    value.get('total_volume'),
                    value.get('avg_transaction'),
                    value.get('unique_customers'),
                    value.get('fraud_count'),
                    datetime.utcnow()
                )
                
                sf_cursor.execute(sql, values)
                messages_processed += 1
                print(f"📊 Aggregate: {value.get('date')} - {value.get('total_transactions')} transactions")
            
            # Commit Kafka offset after successful Snowflake insert
            consumer.commit(msg)
            
        except Exception as e:
            print(f"✗ Error processing message: {e}")
            print(f"  Topic: {topic}, Key: {key}")
            print(f"  Value: {json.dumps(value, indent=2)}")
            errors += 1
            
            # Commit offset anyway to avoid blocking (or log to dead letter queue)
            consumer.commit(msg)
        
        # Commit Snowflake transaction periodically
        if messages_processed % 500 == 0:
            sf_conn.commit()
            print(f"💾 Committed {messages_processed} records to Snowflake")

except KeyboardInterrupt:
    print("\n\nStopping consumer...")
    print(f"📊 Final Statistics:")
    print(f"  Messages processed: {messages_processed}")
    print(f"  Errors: {errors}")
    
finally:
    # Commit any remaining records
    sf_conn.commit()
    
    # Close connections
    sf_cursor.close()
    sf_conn.close()
    consumer.close()
    
    print("✓ Connections closed")
    print("Consumer stopped")
