# ingestion/kafka_lag_monitor.py
"""
Kafka Consumer Lag Monitoring Tool
"""

from kafka import KafkaConsumer, KafkaAdminClient
from kafka.structs import TopicPartition
import json
import time
import logging
from datetime import datetime
from typing import Dict, List, Tuple

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class KafkaLagMonitor:
    """Monitor Kafka consumer lag for the Spark consumer group"""
    
    def __init__(self, bootstrap_servers: str, consumer_group: str):
        self.bootstrap_servers = bootstrap_servers
        self.consumer_group = consumer_group
        
        self.admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='lag-monitor'
        )
        
        self.consumer = KafkaConsumer(
            bootstrap_servers=bootstrap_servers,
            group_id=consumer_group,
            enable_auto_commit=False
        )
    
    def get_consumer_lag(self, topic: str) -> Dict:
        """
        Get consumer lag for a specific topic
        
        Args:
            topic: Topic name
            
        Returns:
            Dictionary with partition lags and total lag
        """
        try:
            # Get partitions for topic
            partitions = self.consumer.partitions_for_topic(topic)
            topic_partitions = [TopicPartition(topic, p) for p in partitions]
            
            # Get end offsets
            end_offsets = self.consumer.end_offsets(topic_partitions)
            
            # Get current committed offsets
            committed_offsets = {}
            for tp in topic_partitions:
                committed = self.consumer.committed(tp)
                if committed is not None:
                    committed_offsets[tp] = committed
            
            # Calculate lag per partition
            partition_lags = {}
            total_lag = 0
            
            for tp in topic_partitions:
                end_offset = end_offsets[tp]
                committed = committed_offsets.get(tp, 0)
                lag = end_offset - committed
                partition_lags[str(tp.partition)] = lag
                total_lag += lag
            
            return {
                'topic': topic,
                'total_lag': total_lag,
                'partition_lags': partition_lags,
                'timestamp': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            logger.error(f"Error getting lag for topic {topic}: {e}")
            return None
    
    def monitor_all_topics(self, topics: List[str]) -> Dict:
        """Monitor lag for multiple topics"""
        results = {}
        for topic in topics:
            lag_info = self.get_consumer_lag(topic)
            if lag_info:
                results[topic] = lag_info
                logger.info(f"Topic {topic}: Total lag = {lag_info['total_lag']:,} messages")
        
        return results
    
    def close(self):
        """Close connections"""
        self.consumer.close()
        self.admin_client.close()

if __name__ == "__main__":
    monitor = KafkaLagMonitor('localhost:9092', 'bank-transaction-consumer')
    
    topics = ['bank-transactions', 'fraud-alerts', 'daily-aggregates', 'dead-letter-queue']
    
    while True:
        results = monitor.monitor_all_topics(topics)
        time.sleep(10)