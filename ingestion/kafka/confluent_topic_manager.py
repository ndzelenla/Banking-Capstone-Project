# scripts/confluent_topic_manager.py
"""
Manage Kafka topics in Confluent Cloud
Supports both command-line arguments and environment variables
"""

import json
import time
import logging
import os
import argparse
from confluent_kafka.admin import AdminClient, NewTopic

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ConfluentTopicManager:
    """Manage topics in Confluent Cloud"""
    
    def __init__(self, bootstrap_servers: str, api_key: str, api_secret: str):
        """Initialize Confluent Cloud admin client"""
        self.bootstrap_servers = bootstrap_servers
        
        # Configure admin client
        admin_config = {
            'bootstrap.servers': bootstrap_servers,
            'security.protocol': 'SASL_SSL',
            'sasl.mechanisms': 'PLAIN',
            'sasl.username': api_key,
            'sasl.password': api_secret,
            'client.id': 'topic_manager'
        }
        
        self.admin_client = AdminClient(admin_config)
        logger.info(f"Connected to Confluent Cloud: {bootstrap_servers}")
    
    def list_topics(self):
        """List all topics"""
        try:
            metadata = self.admin_client.list_topics(timeout=10)
            topics = list(metadata.topics.keys())
            # Filter out internal topics
            topics = [t for t in topics if not t.startswith('__')]
            return topics
        except Exception as e:
            logger.error(f"Failed to list topics: {e}")
            return []
    
    def create_topic(self, name: str, partitions: int, retention_ms: int):
        """Create a topic in Confluent Cloud"""
        try:
            # Check if topic already exists
            existing_topics = self.list_topics()
            if name in existing_topics:
                logger.info(f"Topic {name} already exists")
                return True
            
            # Create new topic
            new_topic = NewTopic(
                topic=name,
                num_partitions=partitions,
                replication_factor=3,  # Confluent Cloud default
                config={
                    'retention.ms': str(retention_ms),
                    'cleanup.policy': 'delete',
                    'compression.type': 'gzip',
                    'min.insync.replicas': '2'
                }
            )
            
            # Create topic
            fs = self.admin_client.create_topics([new_topic])
            
            # Wait for creation to complete
            for topic, f in fs.items():
                try:
                    f.result(timeout=10)
                    logger.info(f"✓ Created topic: {name} ({partitions} partitions)")
                except Exception as e:
                    logger.error(f"Failed to create topic {name}: {e}")
                    return False
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to create topic {name}: {e}")
            return False
    
    def delete_topic(self, name: str):
        """Delete a topic"""
        try:
            fs = self.admin_client.delete_topics([name])
            for topic, f in fs.items():
                f.result(timeout=10)
                logger.info(f"✓ Deleted topic: {topic}")
            return True
        except Exception as e:
            logger.error(f"Failed to delete topic {name}: {e}")
            return False
    
    def setup_all_topics(self):
        """Create all required topics"""
        topics_config = [
            ('bank-transactions', 10, 604800000),    # 7 days
            ('fraud-alerts', 5, 2592000000),         # 30 days
            ('daily-aggregates', 3, 7776000000),     # 90 days
            ('dead-letter-queue', 3, 2592000000),    # 30 days
        ]
        
        print("=" * 60)
        print("Setting up Confluent Cloud Topics")
        print("=" * 60)
        print(f"Bootstrap Servers: {self.bootstrap_servers}")
        print("")
        
        success_count = 0
        for topic_name, partitions, retention in topics_config:
            if self.create_topic(topic_name, partitions, retention):
                success_count += 1
            time.sleep(2)  # Small delay between creations
        
        print("-" * 60)
        print(f"Created {success_count}/{len(topics_config)} topics")
        
        # List all topics
        print("\n📋 Available Topics:")
        topics = self.list_topics()
        for topic in sorted(topics):
            print(f"  • {topic}")
        
        return success_count == len(topics_config)

def main():
    parser = argparse.ArgumentParser(description='Confluent Cloud Topic Manager')
    parser.add_argument('--bootstrap', help='Confluent Cloud bootstrap servers')
    parser.add_argument('--api-key', help='Confluent Cloud API key')
    parser.add_argument('--api-secret', help='Confluent Cloud API secret')
    parser.add_argument('--list', action='store_true', help='List existing topics')
    parser.add_argument('--setup', action='store_true', help='Setup all topics')
    parser.add_argument('--delete', help='Delete specific topic')
    
    args = parser.parse_args()
    
    # Get credentials from args OR environment variables
    bootstrap = args.bootstrap or os.environ.get('CONFLUENT_BOOTSTRAP_SERVERS')
    api_key = args.api_key or os.environ.get('CONFLUENT_API_KEY')
    api_secret = args.api_secret or os.environ.get('CONFLUENT_API_SECRET')
    
    # Check if we have all required credentials
    if not bootstrap or not api_key or not api_secret:
        print("=" * 60)
        print("ERROR: Missing Confluent Cloud credentials!")
        print("=" * 60)
        print("\nOption 1 - Command line arguments:")
        print("  python confluent_topic_manager.py \\")
        print("    --bootstrap <server> \\")
        print("    --api-key <key> \\")
        print("    --api-secret <secret> \\")
        print("    --list")
        print("\nOption 2 - Environment variables:")
        print("  export CONFLUENT_BOOTSTRAP_SERVERS=<server>")
        print("  export CONFLUENT_API_KEY=<key>")
        print("  export CONFLUENT_API_SECRET=<secret>")
        print("  python confluent_topic_manager.py --list")
        print("\nOption 3 - Create .env file:")
        print("  echo 'export CONFLUENT_BOOTSTRAP_SERVERS=<server>' > .env")
        print("  echo 'export CONFLUENT_API_KEY=<key>' >> .env")
        print("  echo 'export CONFLUENT_API_SECRET=<secret>' >> .env")
        print("  source .env")
        print("  python confluent_topic_manager.py --list")
        return
    
    manager = ConfluentTopicManager(
        bootstrap_servers=bootstrap,
        api_key=api_key,
        api_secret=api_secret
    )
    
    if args.list:
        topics = manager.list_topics()
        if topics:
            print("\n" + "=" * 60)
            print("Existing Topics:")
            print("=" * 60)
            for topic in sorted(topics):
                print(f"  • {topic}")
            print(f"\nTotal: {len(topics)} topics")
        else:
            print("\nNo topics found")
            
    elif args.delete:
        confirm = input(f"Are you sure you want to delete topic '{args.delete}'? (y/n): ")
        if confirm.lower() == 'y':
            manager.delete_topic(args.delete)
            
    elif args.setup:
        manager.setup_all_topics()
        
    else:
        parser.print_help()

if __name__ == "__main__":
    main()