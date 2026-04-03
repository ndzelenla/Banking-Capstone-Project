from confluent_kafka import Consumer, KafkaError
import json
import os

api_key = "OMNMZWMSDRBCLTCM"
api_secret = "cfltEFR5c3rTqWK2oypdpYadGCxg4dUFP+ecnPeUoPirQdl1HM/bGBpCsXtggBvA"

conf = {
    'bootstrap.servers': 'pkc-56d1g.eastus.azure.confluent.cloud:9092',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': api_key,
    'sasl.password': api_secret,
    'group.id': 'test-consumer-group',
    'auto.offset.reset': 'latest'
}

consumer = Consumer(conf)
consumer.subscribe(['bank-transactions'])

print("=" * 70)
print("Testing connection to topic: bank-transactions")
print("Waiting for messages... (will wait 30 seconds)")
print("=" * 70)

message_count = 0
import time

try:
    for i in range(30):
        msg = consumer.poll(1.0)
        if msg is None:
            print(f"Second {i+1}: No message received")
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                print(f"Reached end of partition")
                continue
            else:
                print(f"Error: {msg.error()}")
                break
        
        message_count += 1
        value = msg.value().decode('utf-8')
        print(f"\n✓ Message #{message_count} received!")
        print(f"Value: {value}")
        
        # Try to parse as JSON
        try:
            data = json.loads(value)
            print(f"Parsed JSON: {json.dumps(data, indent=2)}")
        except:
            pass
        print("-" * 70)
        
    print(f"\nTotal messages received in 30 seconds: {message_count}")

except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    print("\nTest completed")
