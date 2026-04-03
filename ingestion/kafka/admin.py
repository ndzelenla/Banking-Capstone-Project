"""
Kafka topic administration
"""

import logging
from confluent_kafka.admin import AdminClient, NewTopic
from typing import List

logger = logging.getLogger(__name__)


class KafkaAdmin:
    """Manage Kafka topics"""
    
    def __init__(self, bootstrap_servers: str = "localhost:9092"):
        self.admin_client = AdminClient({'bootstrap.servers': bootstrap_servers})
    
    def create_topics(self, topics: List[dict]) -> dict:
        """
        Create Kafka topics
        
        Args:
            topics: List of topic configs with name, partitions, replication_factor
        
        Returns:
            Dict with creation results
        """
        new_topics = []
        for topic_config in topics:
            new_topic = NewTopic(
                topic=topic_config['name'],
                num_partitions=topic_config.get('partitions', 10),
                replication_factor=topic_config.get('replication_factor', 1),
                config={
                    'retention.ms': str(topic_config.get('retention_ms', 604800000)),  # 7 days
                }
            )
            new_topics.append(new_topic)
        
        results = {}
        fs = self.admin_client.create_topics(new_topics)
        
        for topic, f in fs.items():
            try:
                f.result()
                results[topic] = 'created'
                logger.info(f"Topic {topic} created")
            except Exception as e:
                if "Topic already exists" in str(e):
                    results[topic] = 'exists'
                    logger.info(f"Topic {topic} already exists")
                else:
                    results[topic] = f'failed: {e}'
                    logger.error(f"Failed to create {topic}: {e}")
        
        return results
    
    def list_topics(self) -> List[str]:
        """List all topics"""
        metadata = self.admin_client.list_topics(timeout=10)
        return list(metadata.topics.keys())
    
    def delete_topics(self, topic_names: List[str]) -> dict:
        """Delete topics (use with caution)"""
        results = {}
        fs = self.admin_client.delete_topics(topic_names)
        
        for topic, f in fs.items():
            try:
                f.result()
                results[topic] = 'deleted'
                logger.info(f"Topic {topic} deleted")
            except Exception as e:
                results[topic] = f'failed: {e}'
                logger.error(f"Failed to delete {topic}: {e}")
        
        return results


def setup_kafka_topics():
    """Setup all required topics for the pipeline"""
    
    admin = KafkaAdmin()
    
    topics = [
        {
            'name': 'bank-transactions',
            'partitions': 10,  # One per bank
            'replication_factor': 1,  # 3 in production
            'retention_ms': 604800000  # 7 days
        },
        {
            'name': 'fraud-alerts',
            'partitions': 3,
            'replication_factor': 1,
            'retention_ms': 2592000000  # 30 days
        },
        {
            'name': 'daily-aggregates',
            'partitions': 1,
            'replication_factor': 1,
            'retention_ms': 31536000000  # 1 year
        },
        {
            'name': 'dead-letter-queue',
            'partitions': 3,
            'replication_factor': 1,
            'retention_ms': 2592000000  # 30 days
        }
    ]
    
    print("Creating Kafka topics...")
    results = admin.create_topics(topics)
    
    print("\nCurrent topics:")
    for topic in admin.list_topics():
        print(f"  - {topic}")
    
    return results


if __name__ == "__main__":
    setup_kafka_topics()