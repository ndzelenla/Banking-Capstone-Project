"""
Configuration management for Kafka ingestion layer
Loads configuration from environment variables with validation
"""

import os
import logging
from pathlib import Path
from typing import Dict, Any, Optional
from dataclasses import dataclass, field
from dotenv import load_dotenv

# Load environment variables
load_dotenv(Path(__file__).parent.parent / ".env")

logger = logging.getLogger(__name__)


@dataclass
class KafkaConfig:
    """Kafka configuration settings"""
    bootstrap_servers: str
    
    # Security settings
    security_protocol: str = "PLAINTEXT"  # Default to PLAINTEXT for local
    sasl_mechanism: str = "PLAIN"
    sasl_username: Optional[str] = None
    sasl_password: Optional[str] = None
    ssl_cafile: Optional[str] = None
    
    # Producer configs
    acks: str = "all"  # Wait for all replicas
    retries: int = 10
    max_in_flight_requests_per_connection: int = 1  # Ensures ordering
    compression_type: str = "snappy"
    batch_size: int = 16384
    linger_ms: int = 5
    request_timeout_ms: int = 30000
    enable_idempotence: bool = True  # Exactly-once semantics
    
    # Consumer configs
    group_id: str = "bank-ingestion-group"
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False
    max_poll_records: int = 500
    session_timeout_ms: int = 30000
    heartbeat_interval_ms: int = 3000
    max_poll_interval_ms: int = 300000
    
    def to_producer_config(self) -> Dict[str, Any]:
        """Convert to Confluent Kafka producer config dict"""
        config = {
            "bootstrap.servers": self.bootstrap_servers,
            "acks": self.acks,
            "retries": self.retries,
            "max.in.flight.requests.per.connection": self.max_in_flight_requests_per_connection,
            "compression.type": self.compression_type,
            "batch.size": self.batch_size,
            "linger.ms": self.linger_ms,
            "request.timeout.ms": self.request_timeout_ms,
            "enable.idempotence": self.enable_idempotence,
        }
        
        # Only add security config if credentials are provided
        if self.sasl_username and self.sasl_password:
            config.update({
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": self.sasl_mechanism,
                "sasl.username": self.sasl_username,
                "sasl.password": self.sasl_password,
            })
        else:
            # Use PLAINTEXT for local development
            config["security.protocol"] = "PLAINTEXT"
        
        return config
    
    def to_consumer_config(self) -> Dict[str, Any]:
        """Convert to Confluent Kafka consumer config dict"""
        config = {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": self.auto_offset_reset,
            "enable.auto.commit": self.enable_auto_commit,
            "max.poll.records": self.max_poll_records,
            "session.timeout.ms": self.session_timeout_ms,
            "heartbeat.interval.ms": self.heartbeat_interval_ms,
            "max.poll.interval.ms": self.max_poll_interval_ms,
        }
        
        # Only add security config if credentials are provided
        if self.sasl_username and self.sasl_password:
            config.update({
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": self.sasl_mechanism,
                "sasl.username": self.sasl_username,
                "sasl.password": self.sasl_password,
            })
        else:
            # Use PLAINTEXT for local development
            config["security.protocol"] = "PLAINTEXT"
        
        return config


@dataclass
class TopicConfig:
    """Kafka topic configuration"""
    name: str
    partitions: int
    replication_factor: int
    retention_ms: int
    retention_bytes: Optional[int] = None
    
    def to_admin_config(self) -> Dict[str, Any]:
        """Convert to Kafka admin configuration"""
        return {
            "num_partitions": self.partitions,
            "replication_factor": self.replication_factor,
            "config": {
                "retention.ms": str(self.retention_ms),
                **({"retention.bytes": str(self.retention_bytes)} if self.retention_bytes else {})
            }
        }


class IngestionConfig:
    """Main ingestion configuration"""
    
    def __init__(self):
        """Initialize configuration from environment"""
        
        # Check if running locally
        bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        is_local = "localhost" in bootstrap or "127.0.0.1" in bootstrap
        
        # Kafka configuration
        self.kafka = KafkaConfig(
            bootstrap_servers=bootstrap,
            security_protocol="PLAINTEXT" if is_local else "SASL_SSL",
            sasl_username=os.getenv("KAFKA_API_KEY") if not is_local else None,
            sasl_password=os.getenv("KAFKA_API_SECRET") if not is_local else None,
        )
        
        # Topic configurations
        replication_factor = int(os.getenv("TOPIC_REPLICATION_FACTOR", "1" if is_local else "3"))
        
        self.topics = {
            "bank_transactions": TopicConfig(
                name=os.getenv("TOPIC_TRANSACTIONS", "bank-transactions"),
                partitions=int(os.getenv("TOPIC_TRANSACTIONS_PARTITIONS", "10")),
                replication_factor=replication_factor,
                retention_ms=int(os.getenv("TOPIC_RETENTION_MS", "604800000")),  # 7 days
                retention_bytes=int(os.getenv("TOPIC_RETENTION_BYTES", str(50 * 1024 * 1024 * 1024)))  # 50 GB
            ),
            "fraud_alerts": TopicConfig(
                name=os.getenv("TOPIC_FRAUD_ALERTS", "fraud-alerts"),
                partitions=int(os.getenv("TOPIC_FRAUD_ALERTS_PARTITIONS", "3")),
                replication_factor=replication_factor,
                retention_ms=int(os.getenv("TOPIC_FRAUD_RETENTION_MS", "2592000000")),  # 30 days
            ),
            "daily_aggregates": TopicConfig(
                name=os.getenv("TOPIC_DAILY_AGGREGATES", "daily-aggregates"),
                partitions=int(os.getenv("TOPIC_DAILY_PARTITIONS", "1")),
                replication_factor=replication_factor,
                retention_ms=int(os.getenv("TOPIC_DAILY_RETENTION_MS", "31536000000")),  # 1 year
            ),
            "dead_letter_queue": TopicConfig(
                name=os.getenv("TOPIC_DEAD_LETTER", "dead-letter-queue"),
                partitions=int(os.getenv("TOPIC_DLQ_PARTITIONS", "3")),
                replication_factor=replication_factor,
                retention_ms=int(os.getenv("TOPIC_DLQ_RETENTION_MS", "2592000000")),  # 30 days
            ),
        }
        
        # Batch processing settings
        self.batch_size = int(os.getenv("BATCH_SIZE", "100"))
        self.flush_interval_seconds = int(os.getenv("FLUSH_INTERVAL_SECONDS", "10"))
        
        # Validation settings
        self.validation_enabled = os.getenv("VALIDATION_ENABLED", "true").lower() == "true"
        self.dead_letter_enabled = os.getenv("DEAD_LETTER_ENABLED", "true").lower() == "true"
        
        # Bank configurations (for 10 banks)
        self.banks = {}
        for i in range(1, 11):
            bank_id = f"B{i:03d}"
            self.banks[bank_id] = {
                "name": f"Bank {i:03d}",
                "api_key": os.getenv(f"BANK_{bank_id}_API_KEY"),
                "webhook_url": os.getenv(f"BANK_{bank_id}_WEBHOOK_URL"),
                "rate_limit": int(os.getenv(f"BANK_{bank_id}_RATE_LIMIT", "1000")),
            }
    
    def validate(self) -> bool:
        """Validate configuration"""
        required_vars = ["KAFKA_BOOTSTRAP_SERVERS"]
        
        # Only require credentials if not local
        if "localhost" not in self.kafka.bootstrap_servers:
            required_vars.extend(["KAFKA_API_KEY", "KAFKA_API_SECRET"])
        
        missing = []
        for var in required_vars:
            if var == "KAFKA_BOOTSTRAP_SERVERS":
                if not self.kafka.bootstrap_servers:
                    missing.append(var)
            elif var == "KAFKA_API_KEY" and not self.kafka.sasl_username:
                missing.append(var)
            elif var == "KAFKA_API_SECRET" and not self.kafka.sasl_password:
                missing.append(var)
        
        if missing:
            logger.error(f"Missing required configuration: {missing}")
            return False
            
        return True


# Global config instance
config = IngestionConfig()