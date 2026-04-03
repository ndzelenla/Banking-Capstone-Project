"""
Kafka Producer for Confluent Cloud with multi-bank parallel ingestion
Updated to use confluent_config.py for credentials
"""

import json
import uuid
import random
import time
import logging
import sys
import os
from datetime import datetime
from typing import Dict, List, Optional
from dataclasses import dataclass, asdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from confluent_kafka import Producer, KafkaError, KafkaException
import threading

# Add current directory to path for config import
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Import configuration
try:
    from confluent_config import get_confluent_config, MY_CONFLUENT_CONFIG
    # Try to use MY_CONFLUENT_CONFIG if it exists, otherwise use get_confluent_config()
    if 'MY_CONFLUENT_CONFIG' in dir():
        config = MY_CONFLUENT_CONFIG
        logging.info("Using credentials from MY_CONFLUENT_CONFIG")
    else:
        config = get_confluent_config()
        logging.info("Using credentials from get_confluent_config()")
except ImportError as e:
    logging.error(f"Could not import confluent_config: {e}")
    logging.error("Please ensure confluent_config.py exists in the same directory")
    sys.exit(1)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

@dataclass
class Transaction:
    """Transaction data model"""
    transaction_id: str
    bank_id: str
    account_from: str
    account_to: str
    transaction_type: str
    amount: float
    currency: str
    timestamp: str
    branch_code: str
    status: str
    is_fraud: bool = False
    fraud_score: float = 0.0
    customer_id: str = ""
    merchant: str = ""
    location: str = ""
    ip_address: str = ""

class ConfluentCloudProducer:
    """
    Kafka producer for Confluent Cloud with:
    - Multi-bank parallel ingestion
    - Delivery reports and error handling
    - SASL_SSL authentication
    - Metrics collection
    """
    
    def __init__(
        self,
        bootstrap_servers: str = None,
        api_key: str = None,
        api_secret: str = None,
        banks: List[str] = None,
        fraud_rate: float = 0.05
    ):
        """
        Initialize Confluent Cloud Kafka producer
        
        Args:
            bootstrap_servers: Confluent Cloud bootstrap servers (optional, uses config if not provided)
            api_key: Confluent Cloud API key (optional, uses config if not provided)
            api_secret: Confluent Cloud API secret (optional, uses config if not provided)
            banks: List of bank IDs
            fraud_rate: Probability of fraudulent transaction
        """
        # Use provided credentials or fall back to config
        self.bootstrap_servers = bootstrap_servers or config.bootstrap_servers
        self.api_key = api_key or config.api_key
        self.api_secret = api_secret or config.api_secret
        
        # Validate credentials
        if not self.bootstrap_servers or not self.api_key or not self.api_secret:
            raise ValueError(
                "Missing required credentials. Please ensure confluent_config.py has:\n"
                "  - bootstrap_servers\n"
                "  - api_key\n"
                "  - api_secret"
            )
        
        self.banks = banks or [f"BANK_{i:03d}" for i in range(1, 11)]
        self.fraud_rate = fraud_rate
        
        # Configure producer
        producer_config = {
            'bootstrap.servers': self.bootstrap_servers,
            'security.protocol': getattr(config, 'security_protocol', 'SASL_SSL'),
            'sasl.mechanisms': getattr(config, 'sasl_mechanism', 'PLAIN'),
            'sasl.username': self.api_key,
            'sasl.password': self.api_secret,
            'acks': 'all',
            'retries': 5,
            'retry.backoff.ms': 1000,
            'compression.type': 'gzip',
            'batch.size': 16384,
            'linger.ms': 10,
            'enable.idempotence': True,
            'max.in.flight.requests.per.connection': 5,
            'delivery.timeout.ms': 30000,
            'request.timeout.ms': 30000
        }
        
        self.producer = Producer(producer_config)
        
        # Metrics
        self.metrics = {
            'transactions_sent': 0,
            'fraud_alerts_sent': 0,
            'aggregates_sent': 0,
            'dlq_sent': 0,
            'errors': 0,
            'start_time': datetime.utcnow(),
            'bank_metrics': {bank: {'sent': 0, 'fraud': 0} for bank in self.banks}
        }
        
        # Bank-specific rate limits (transactions per second)
        self.bank_rates = {bank: random.randint(5, 20) for bank in self.banks}
        
        # Lock for thread-safe metrics
        self.metrics_lock = threading.Lock()
        
        logger.info(f"Initialized Confluent Cloud producer for {len(self.banks)} banks")
        logger.info(f"Bootstrap servers: {self.bootstrap_servers}")
        logger.info(f"Bank rate limits (TPS): {self.bank_rates}")
    
    def delivery_report(self, err, msg):
        """Callback for message delivery reports"""
        if err is not None:
            with self.metrics_lock:
                self.metrics['errors'] += 1
            logger.error(f"Message delivery failed: {err}")
        else:
            topic = msg.topic()
            with self.metrics_lock:
                if topic == 'bank-transactions':
                    self.metrics['transactions_sent'] += 1
                elif topic == 'fraud-alerts':
                    self.metrics['fraud_alerts_sent'] += 1
                elif topic == 'daily-aggregates':
                    self.metrics['aggregates_sent'] += 1
                elif topic == 'dead-letter-queue':
                    self.metrics['dlq_sent'] += 1
                
                # Update bank metrics
                bank_id = msg.key().decode('utf-8') if msg.key() else None
                if bank_id and bank_id in self.metrics['bank_metrics']:
                    if topic == 'bank-transactions':
                        self.metrics['bank_metrics'][bank_id]['sent'] += 1
                    elif topic == 'fraud-alerts':
                        self.metrics['bank_metrics'][bank_id]['fraud'] += 1
    
    def generate_transaction(self, bank_id: str) -> Dict:
        """Generate a realistic transaction"""
        transaction_types = ['DEPOSIT', 'WITHDRAWAL', 'TRANSFER', 'PAYMENT', 'CREDIT']
        currencies = ['USD', 'EUR', 'GBP', 'CAD', 'JPY', 'AUD', 'CHF']
        
        # Determine if this is a fraudulent transaction
        is_fraud = random.random() < self.fraud_rate
        
        # Generate fraud score
        if is_fraud:
            fraud_score = random.uniform(60, 95)
            amount = round(random.uniform(5000, 50000), 2)
        else:
            fraud_score = random.uniform(0, 30)
            amount = round(random.uniform(10, 5000), 2)
        
        # Generate timestamp with some variation
        timestamp = datetime.utcnow()
        
        transaction = Transaction(
            transaction_id=str(uuid.uuid4()),
            bank_id=bank_id,
            account_from=f"ACC{random.randint(100000, 999999)}",
            account_to=f"ACC{random.randint(100000, 999999)}",
            transaction_type=random.choice(transaction_types),
            amount=amount,
            currency=random.choice(currencies),
            timestamp=timestamp.isoformat(),
            branch_code=f"BR{random.randint(1, 200):03d}",
            status='COMPLETED',
            is_fraud=is_fraud,
            fraud_score=fraud_score,
            customer_id=f"CUST{random.randint(10000, 99999)}",
            merchant=f"Merchant_{random.randint(1, 500)}",
            location=f"Location_{random.randint(1, 100)}",
            ip_address=f"{random.randint(1, 255)}.{random.randint(1, 255)}.{random.randint(1, 255)}.{random.randint(1, 255)}"
        )
        
        return asdict(transaction)
    
    def send_to_topic(self, topic: str, key: str, value: Dict) -> bool:
        """
        Send message to Kafka topic
        
        Args:
            topic: Kafka topic name
            key: Message key (bank_id)
            value: Message value
            
        Returns:
            Success boolean
        """
        try:
            self.producer.produce(
                topic=topic,
                key=key,
                value=json.dumps(value),
                callback=self.delivery_report
            )
            self.producer.poll(0)  # Trigger callbacks
            return True
            
        except KafkaException as e:
            logger.error(f"Failed to send to {topic}: {e}")
            with self.metrics_lock:
                self.metrics['errors'] += 1
            return False
    
    def send_transaction(self, bank_id: str, transaction: Dict) -> bool:
        """
        Send transaction to appropriate topic based on fraud status
        """
        # Route to fraud topic if flagged
        if transaction.get('is_fraud', False):
            topic = 'fraud-alerts'
        else:
            topic = 'bank-transactions'
        
        return self.send_to_topic(topic, bank_id, transaction)
    
    def send_to_dlq(self, data: Dict, error_message: str) -> bool:
        """
        Send failed messages to Dead Letter Queue
        """
        dlq_message = {
            'original_data': data,
            'error': error_message,
            'timestamp': datetime.utcnow().isoformat(),
            'retry_count': 0,
            'source': 'confluent_producer'
        }
        
        return self.send_to_topic('dead-letter-queue', 
                                 data.get('bank_id', 'unknown'), 
                                 dlq_message)
    
    def process_bank_stream(self, bank_id: str, duration_minutes: int = None):
        """
        Process continuous stream for a single bank
        """
        logger.info(f"Starting stream for {bank_id} at {self.bank_rates[bank_id]} TPS")
        start_time = datetime.utcnow()
        batch_count = 0
        
        while True:
            try:
                # Generate and send transaction
                transaction = self.generate_transaction(bank_id)
                success = self.send_transaction(bank_id, transaction)
                
                if not success:
                    self.send_to_dlq(transaction, "Failed to send to primary topic")
                
                batch_count += 1
                
                # Send daily aggregate every 100 transactions
                if batch_count % 100 == 0:
                    aggregate = self.generate_daily_aggregate(bank_id)
                    self.send_to_topic('daily-aggregates', bank_id, aggregate)
                
                # Log progress every 1000 transactions
                if batch_count % 1000 == 0:
                    with self.metrics_lock:
                        logger.info(f"{bank_id}: Sent {batch_count} transactions, "
                                   f"Fraud: {self.metrics['bank_metrics'][bank_id]['fraud']}")
                
                # Respect bank rate limit
                time.sleep(1 / self.bank_rates[bank_id])
                
                # Check duration limit
                if duration_minutes and (datetime.utcnow() - start_time).seconds > duration_minutes * 60:
                    logger.info(f"Completed {duration_minutes} minute run for {bank_id}")
                    break
                    
            except Exception as e:
                logger.error(f"Error in {bank_id} stream: {e}")
                with self.metrics_lock:
                    self.metrics['errors'] += 1
                time.sleep(5)
        
        # Flush any pending messages
        self.producer.flush()
    
    def generate_daily_aggregate(self, bank_id: str) -> Dict:
        """Generate daily aggregate data"""
        return {
            'aggregate_id': str(uuid.uuid4()),
            'bank_id': bank_id,
            'date': datetime.utcnow().date().isoformat(),
            'total_transactions': random.randint(1000, 50000),
            'total_volume': round(random.uniform(50000, 5000000), 2),
            'avg_transaction': round(random.uniform(50, 500), 2),
            'unique_customers': random.randint(500, 10000),
            'fraud_count': random.randint(0, 50),
            'timestamp': datetime.utcnow().isoformat()
        }
    
    def start_parallel_ingestion(self, duration_minutes: int = None, max_workers: int = None):
        """
        Start parallel ingestion for all banks
        """
        max_workers = max_workers or len(self.banks)
        logger.info(f"Starting parallel ingestion for {len(self.banks)} banks with {max_workers} workers")
        logger.info("=" * 80)
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = []
            for bank_id in self.banks:
                future = executor.submit(self.process_bank_stream, bank_id, duration_minutes)
                futures.append(future)
            
            # Wait for all banks to complete
            for future in as_completed(futures):
                try:
                    future.result()
                except Exception as e:
                    logger.error(f"Bank stream failed: {e}")
        
        self.print_metrics()
    
    def print_metrics(self):
        """Print ingestion metrics"""
        runtime = (datetime.utcnow() - self.metrics['start_time']).seconds
        logger.info("=" * 80)
        logger.info("INGESTION METRICS SUMMARY")
        logger.info("=" * 80)
        logger.info(f"Runtime: {runtime} seconds ({runtime/60:.1f} minutes)")
        logger.info(f"Total Transactions Sent: {self.metrics['transactions_sent']:,}")
        logger.info(f"Fraud Alerts Sent: {self.metrics['fraud_alerts_sent']:,}")
        logger.info(f"Daily Aggregates Sent: {self.metrics['aggregates_sent']:,}")
        logger.info(f"DLQ Messages: {self.metrics['dlq_sent']:,}")
        logger.info(f"Errors: {self.metrics['errors']:,}")
        logger.info(f"Throughput: {self.metrics['transactions_sent'] / max(runtime, 1):.2f} TPS")
        
        logger.info("\nBank Breakdown:")
        for bank, metrics in self.metrics['bank_metrics'].items():
            if metrics['sent'] > 0:
                fraud_rate = (metrics['fraud'] / metrics['sent']) * 100
                logger.info(f"  {bank}: {metrics['sent']:,} txns, {metrics['fraud']:,} fraud ({fraud_rate:.1f}%)")
        
        logger.info("=" * 80)
    
    def close(self):
        """Close producer connections"""
        self.producer.flush()
        logger.info("Producer closed")

# CLI Interface
if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='Confluent Cloud Bank Transaction Producer')
    parser.add_argument('--bootstrap', help='Confluent Cloud bootstrap servers (optional, uses config if not provided)')
    parser.add_argument('--api-key', help='Confluent Cloud API key (optional, uses config if not provided)')
    parser.add_argument('--api-secret', help='Confluent Cloud API secret (optional, uses config if not provided)')
    parser.add_argument('--duration', type=int, help='Duration in minutes')
    parser.add_argument('--fraud-rate', type=float, default=0.05, help='Fraud rate (0-1)')
    parser.add_argument('--banks', nargs='+', help='Specific bank IDs')
    parser.add_argument('--workers', type=int, help='Number of parallel workers')
    
    args = parser.parse_args()
    
    # Use command line args if provided, otherwise use config
    bootstrap = args.bootstrap
    api_key = args.api_key
    api_secret = args.api_secret
    
    # If credentials not provided via CLI, they'll be loaded from config in the constructor
    try:
        producer = ConfluentCloudProducer(
            bootstrap_servers=bootstrap,
            api_key=api_key,
            api_secret=api_secret,
            banks=args.banks,
            fraud_rate=args.fraud_rate
        )
        
        logger.info("=" * 80)
        logger.info("Starting Kafka Producer")
        logger.info("=" * 80)
        
        producer.start_parallel_ingestion(
            duration_minutes=args.duration,
            max_workers=args.workers
        )
    except KeyboardInterrupt:
        logger.info("Stopping producer...")
    except Exception as e:
        logger.error(f"Producer failed: {e}")
        sys.exit(1)
    finally:
        if 'producer' in locals():
            producer.close()
