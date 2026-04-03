# tests/pipeline_testing.py
"""
Comprehensive Testing Framework for Bank Pipeline
Includes normal load, burst load, and malformed records scenarios
"""

import json
import time
import random
import uuid
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
from kafka import KafkaProducer
import snowflake.connector
import pandas as pd

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class BankPipelineTester:
    """
    Comprehensive testing framework for bank transaction pipeline
    """
    
    def __init__(
        self,
        kafka_bootstrap: str = "localhost:9092",
        snowflake_config: Dict = None
    ):
        self.kafka_bootstrap = kafka_bootstrap
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: v.encode('utf-8') if v else None
        )
        
        self.snowflake_config = snowflake_config or {
            'account': 'your_account',
            'user': 'your_user',
            'password': 'your_password',
            'database': 'BANK_DATA',
            'schema': 'MART'
        }
        
        self.banks = [f"BANK_{i:03d}" for i in range(1, 11)]
        
    def generate_transaction(self, bank_id: str, is_malformed: bool = False) -> Dict:
        """
        Generate a transaction (optionally malformed for testing)
        """
        if is_malformed:
            return self.generate_malformed_transaction(bank_id)
        
        transaction_types = ['DEPOSIT', 'WITHDRAWAL', 'TRANSFER', 'PAYMENT', 'CREDIT']
        currencies = ['USD', 'EUR', 'GBP', 'CAD']
        
        is_fraud = random.random() < 0.05
        
        return {
            'transaction_id': str(uuid.uuid4()),
            'bank_id': bank_id,
            'account_from': f"ACC{random.randint(100000, 999999)}",
            'account_to': f"ACC{random.randint(100000, 999999)}",
            'transaction_type': random.choice(transaction_types),
            'amount': round(random.uniform(10, 5000), 2),
            'currency': random.choice(currencies),
            'timestamp': datetime.utcnow().isoformat(),
            'branch_code': f"BR{random.randint(1, 200):03d}",
            'status': 'COMPLETED',
            'is_fraud': is_fraud,
            'fraud_score': random.uniform(0, 95),
            'customer_id': f"CUST{random.randint(10000, 99999)}"
        }
    
    def generate_malformed_transaction(self, bank_id: str) -> Dict:
        """
        Generate malformed transaction for testing
        """
        malformed_types = [
            "missing_transaction_id",
            "negative_amount",
            "invalid_currency",
            "null_bank_id",
            "invalid_transaction_type"
        ]
        
        malformed_type = random.choice(malformed_types)
        transaction = self.generate_transaction(bank_id, is_malformed=False)
        
        if malformed_type == "missing_transaction_id":
            transaction['transaction_id'] = None
        elif malformed_type == "negative_amount":
            transaction['amount'] = -random.uniform(10, 1000)
        elif malformed_type == "invalid_currency":
            transaction['currency'] = 'INVALID'
        elif malformed_type == "null_bank_id":
            transaction['bank_id'] = None
        elif malformed_type == "invalid_transaction_type":
            transaction['transaction_type'] = 'INVALID_TYPE'
        
        return transaction
    
    def scenario_normal_load(self, duration_minutes: int = 10, tps: int = 100) -> Dict:
        """
        Scenario 1: Normal load test
        Send consistent transaction flow for specified duration
        """
        logger.info(f"Scenario 1: Normal Load Test - {tps} TPS for {duration_minutes} minutes")
        
        start_time = datetime.utcnow()
        expected_count = duration_minutes * 60 * tps
        actual_sent = 0
        
        # Send transactions
        end_time = start_time + timedelta(minutes=duration_minutes)
        
        while datetime.utcnow() < end_time:
            for bank in self.banks:
                transaction = self.generate_transaction(bank)
                self.producer.send('bank-transactions', key=bank, value=transaction)
                actual_sent += 1
            
            # Wait to maintain TPS
            time.sleep(len(self.banks) / tps)
        
        logger.info(f"Sent {actual_sent} transactions")
        
        # Wait for processing (3 minutes for data to flow through)
        logger.info("Waiting 3 minutes for processing...")
        time.sleep(180)
        
        # Validate results
        results = self.validate_pipeline_results(start_time, expected_count)
        
        return {
            "scenario": "normal_load",
            "expected_count": expected_count,
            "actual_sent": actual_sent,
            "actual_received": results["actual_count"],
            "latency_p95": results["p95_latency"],
            "success": results["success"]
        }
    
    def scenario_burst_load(self, burst_duration: int = 2, burst_tps: int = 5000) -> Dict:
        """
        Scenario 2: Burst load test
        Simulate end-of-day settlement with high TPS
        """
        logger.info(f"Scenario 2: Burst Load Test - {burst_tps} TPS for {burst_duration} minutes")
        
        start_time = datetime.utcnow()
        expected_count = burst_duration * 60 * burst_tps
        actual_sent = 0
        batch_size = 1000
        
        # Send burst traffic
        end_time = start_time + timedelta(minutes=burst_duration)
        batch_interval = batch_size / burst_tps
        
        while datetime.utcnow() < end_time:
            batch_start = datetime.utcnow()
            
            # Send batch of transactions
            for i in range(batch_size):
                bank = random.choice(self.banks)
                transaction = self.generate_transaction(bank)
                self.producer.send('bank-transactions', key=bank, value=transaction)
                actual_sent += 1
            
            # Wait to maintain TPS
            elapsed = (datetime.utcnow() - batch_start).seconds
            if elapsed < batch_interval:
                time.sleep(batch_interval - elapsed)
        
        logger.info(f"Sent {actual_sent} transactions in burst")
        
        # Monitor recovery (check every minute for 10 minutes)
        recovery_time = None
        for i in range(10):
            time.sleep(60)
            lag = self.get_kafka_lag()
            if lag < 1000 and recovery_time is None:
                recovery_time = i + 1
                logger.info(f"Recovered after {recovery_time} minutes")
        
        # Validate results
        results = self.validate_pipeline_results(start_time, expected_count)
        
        return {
            "scenario": "burst_load",
            "expected_count": expected_count,
            "actual_sent": actual_sent,
            "actual_received": results["actual_count"],
            "message_loss": expected_count - results["actual_count"],
            "recovery_time_minutes": recovery_time,
            "success": results["success"] and results["actual_count"] == expected_count
        }
    
    def scenario_malformed_records(self, malformed_count: int = 200) -> Dict:
        """
        Scenario 3: Malformed records test
        Send invalid records and verify they're routed to DLQ
        """
        logger.info(f"Scenario 3: Malformed Records Test - Sending {malformed_count} malformed records")
        
        start_time = datetime.utcnow()
        
        # Send malformed records
        for i in range(malformed_count):
            bank = random.choice(self.banks)
            transaction = self.generate_malformed_transaction(bank)
            self.producer.send('bank-transactions', key=bank, value=transaction)
        
        logger.info(f"Sent {malformed_count} malformed records")
        
        # Wait for processing
        time.sleep(60)
        
        # Check DLQ count
        dlq_count = self.get_dlq_count(start_time)
        
        # Check valid records count (should be 0)
        valid_count = self.get_valid_records_count(start_time)
        
        return {
            "scenario": "malformed_records",
            "malformed_sent": malformed_count,
            "dlq_received": dlq_count,
            "valid_records": valid_count,
            "success": dlq_count == malformed_count and valid_count == 0
        }
    
    def validate_pipeline_results(self, start_time: datetime, expected_count: int) -> Dict:
        """
        Validate pipeline results against expectations
        """
        conn = snowflake.connector.connect(**self.snowflake_config)
        cursor = conn.cursor()
        
        # Get actual count
        cursor.execute("""
            SELECT COUNT(*) as count
            FROM BANK_DATA.MART.TRANSACTIONS_FACT
            WHERE event_time > %s
        """, (start_time,))
        
        actual_count = cursor.fetchone()[0]
        
        # Get latency metrics
        cursor.execute("""
            SELECT 
                PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_seconds) as p95_latency,
                PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY latency_seconds) as p99_latency
            FROM BANK_DATA.MART.TRANSACTIONS_FACT
            WHERE event_time > %s
        """, (start_time,))
        
        latency_row = cursor.fetchone()
        p95_latency = latency_row[0] or 0
        p99_latency = latency_row[1] or 0
        
        cursor.close()
        conn.close()
        
        success = (
            actual_count == expected_count and
            p95_latency < 180  # 3 minutes
        )
        
        return {
            "actual_count": actual_count,
            "p95_latency": p95_latency,
            "p99_latency": p99_latency,
            "success": success
        }
    
    def get_kafka_lag(self) -> int:
        """
        Get current Kafka consumer lag
        """
        from kafka import KafkaConsumer
        from kafka.structs import TopicPartition
        
        consumer = KafkaConsumer(
            bootstrap_servers=self.kafka_bootstrap,
            group_id='bank-transaction-consumer',
            enable_auto_commit=False
        )
        
        total_lag = 0
        topic = 'bank-transactions'
        
        partitions = consumer.partitions_for_topic(topic)
        topic_partitions = [TopicPartition(topic, p) for p in partitions]
        
        end_offsets = consumer.end_offsets(topic_partitions)
        
        for tp in topic_partitions:
            committed = consumer.committed(tp) or 0
            lag = end_offsets[tp] - committed
            total_lag += lag
        
        consumer.close()
        return total_lag
    
    def get_dlq_count(self, start_time: datetime) -> int:
        """
        Get DLQ count from Azure Storage
        """
        # Simplified - would query Azure Storage
        return 0
    
    def get_valid_records_count(self, start_time: datetime) -> int:
        """
        Get valid records count from staging
        """
        conn = snowflake.connector.connect(**self.snowflake_config)
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT COUNT(*) as count
            FROM BANK_DATA.STAGING.STG_TRANSACTIONS
            WHERE processing_time > %s
        """, (start_time,))
        
        count = cursor.fetchone()[0]
        cursor.close()
        conn.close()
        
        return count
    
    def run_all_scenarios(self) -> Dict:
        """
        Run all test scenarios and generate report
        """
        logger.info("=" * 80)
        logger.info("Starting Comprehensive Pipeline Testing")
        logger.info("=" * 80)
        
        results = {
            "test_run_id": str(uuid.uuid4()),
            "timestamp": datetime.utcnow().isoformat(),
            "scenarios": []
        }
        
        # Run normal load test
        logger.info("\n[1/3] Running Normal Load Test...")
        normal_result = self.scenario_normal_load(duration_minutes=10, tps=100)
        results["scenarios"].append(normal_result)
        logger.info(f"Normal Load Test: {'✓ PASSED' if normal_result['success'] else '✗ FAILED'}")
        
        # Run burst load test
        logger.info("\n[2/3] Running Burst Load Test...")
        burst_result = self.scenario_burst_load(burst_duration=2, burst_tps=5000)
        results["scenarios"].append(burst_result)
        logger.info(f"Burst Load Test: {'✓ PASSED' if burst_result['success'] else '✗ FAILED'}")
        
        # Run malformed records test
        logger.info("\n[3/3] Running Malformed Records Test...")
        malformed_result = self.scenario_malformed_records(malformed_count=200)
        results["scenarios"].append(malformed_result)
        logger.info(f"Malformed Records Test: {'✓ PASSED' if malformed_result['success'] else '✗ FAILED'}")
        
        # Summary
        results["summary"] = {
            "total_scenarios": 3,
            "passed": sum(1 for s in results["scenarios"] if s["success"]),
            "failed": sum(1 for s in results["scenarios"] if not s["success"])
        }
        
        logger.info("=" * 80)
        logger.info(f"Test Summary: {results['summary']['passed']}/{results['summary']['total_scenarios']} passed")
        logger.info("=" * 80)
        
        return results

# Airflow task wrapper
def run_pipeline_tests_task(**context):
    """Airflow task to run pipeline tests"""
    tester = BankPipelineTester(
        kafka_bootstrap=Variable.get("kafka_bootstrap_servers", "localhost:9092"),
        snowflake_config={
            'account': Variable.get("snowflake_account"),
            'user': Variable.get("snowflake_user"),
            'password': Variable.get("snowflake_password"),
            'database': 'BANK_DATA',
            'schema': 'MART'
        }
    )
    
    results = tester.run_all_scenarios()
    context['ti'].xcom_push(key='test_results', value=results)
    
    if results["summary"]["failed"] > 0:
        raise AirflowException(f"Pipeline tests failed: {results['summary']['failed']} scenarios failed")
    
    return results