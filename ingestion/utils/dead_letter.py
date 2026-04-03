"""
Dead letter queue handler for failed transactions
"""

import json
import logging
from typing import Dict, Any, Optional
from datetime import datetime, timezone

from ..producers.base_producer import KafkaProducerWrapper
from ..config import config

logger = logging.getLogger(__name__)


class DeadLetterHandler:
    """Handles dead letter queue operations"""
    
    def __init__(self, topic: str = None):
        self.topic = topic or config.topics["dead_letter_queue"].name
        self.producer = KafkaProducerWrapper(self.topic)
        logger.info(f"Dead letter handler initialized for topic: {self.topic}")
    
    def send_failed(
        self,
        original_message: Any,
        error: str,
        error_type: str,
        metadata: Optional[Dict[str, Any]] = None
    ):
        """
        Send failed message to dead letter queue
        
        Args:
            original_message: Original message that failed
            error: Error description
            error_type: Type of error (e.g., "SCHEMA_VALIDATION", "PARSE_ERROR")
            metadata: Additional metadata
        """
        dead_letter_entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "error_type": error_type,
            "error": error,
            "original_message": original_message,
        }
        
        if metadata:
            dead_letter_entry["metadata"] = metadata
        
        try:
            self.producer.produce(
                value=dead_letter_entry,
                key=error_type,
                headers={"error_type": error_type}
            )
            logger.debug(f"Sent to dead letter queue: {error_type}")
        except Exception as e:
            logger.error(f"Failed to send to dead letter queue: {e}")
    
    def close(self):
        """Close producer"""
        self.producer.close()