"""
Data models and schemas for banking transactions
"""

import json
import hashlib
from datetime import datetime, timezone
from typing import Optional, Dict, Any, List
from dataclasses import dataclass, field, asdict
from enum import Enum


class TransactionType(str, Enum):
    """Transaction type enumeration"""
    DEPOSIT = "DEPOSIT"
    WITHDRAWAL = "WITHDRAWAL"
    TRANSFER = "TRANSFER"
    FEE = "FEE"
    INTEREST = "INTEREST"
    REVERSAL = "REVERSAL"


class ValidationStatus(str, Enum):
    """Validation status enumeration"""
    PASSED = "PASSED"
    FAILED_SCHEMA = "FAILED_SCHEMA"
    FAILED_BUSINESS_RULES = "FAILED_BUSINESS_RULES"
    MANUAL_REVIEW = "MANUAL_REVIEW"


class FraudSeverity(str, Enum):
    """Fraud severity levels"""
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


@dataclass
class RawTransaction:
    """Raw transaction from bank"""
    transaction_id: str
    bank_id: str
    account_number: str
    transaction_type: str
    amount: float
    currency: str
    timestamp: str
    counterparty_account: str
    counterparty_bank: Optional[str] = None
    description: Optional[str] = None
    reference_id: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary"""
        return {k: v for k, v in asdict(self).items() if v is not None}
    
    def to_json(self) -> str:
        """Convert to JSON string"""
        return json.dumps(self.to_dict())
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'RawTransaction':
        """Create from dictionary"""
        return cls(
            transaction_id=data.get("transaction_id"),
            bank_id=data.get("bank_id"),
            account_number=data.get("account_number"),
            transaction_type=data.get("transaction_type"),
            amount=data.get("amount"),
            currency=data.get("currency"),
            timestamp=data.get("timestamp"),
            counterparty_account=data.get("counterparty_account"),
            counterparty_bank=data.get("counterparty_bank"),
            description=data.get("description"),
            reference_id=data.get("reference_id"),
        )


@dataclass
class EnrichedTransaction:
    """Enriched transaction with metadata"""
    raw_transaction: RawTransaction
    ingestion_timestamp: str
    processing_timestamp: str
    data_hash: str
    validation_status: ValidationStatus
    validation_errors: List[str] = field(default_factory=list)
    fraud_score: float = 0.0
    fraud_flags: List[str] = field(default_factory=list)
    fraud_severity: Optional[FraudSeverity] = None
    anonymized_account: Optional[str] = None
    
    def __post_init__(self):
        """Post-initialization processing"""
        if not self.ingestion_timestamp:
            self.ingestion_timestamp = datetime.now(timezone.utc).isoformat()
        if not self.data_hash:
            self.data_hash = self._calculate_hash()
        if self.anonymized_account is None and self.raw_transaction.account_number:
            self.anonymized_account = self._anonymize_account(
                self.raw_transaction.account_number
            )
    
    def _calculate_hash(self) -> str:
        """Calculate SHA-256 hash of raw transaction for tamper detection"""
        raw_json = self.raw_transaction.to_json()
        return hashlib.sha256(raw_json.encode()).hexdigest()
    
    @staticmethod
    def _anonymize_account(account_number: str) -> str:
        """Anonymize account number for analytics"""
        if len(account_number) <= 4:
            return "****"
        return f"****{account_number[-4:]}"
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary"""
        result = asdict(self)
        result["raw_transaction"] = self.raw_transaction.to_dict()
        result["validation_status"] = self.validation_status.value
        result["fraud_severity"] = self.fraud_severity.value if self.fraud_severity else None
        return result
    
    def to_json(self) -> str:
        """Convert to JSON string"""
        return json.dumps(self.to_dict())


@dataclass
class FraudAlert:
    """Fraud alert message"""
    alert_id: str
    transaction_id: str
    bank_id: str
    fraud_score: float
    fraud_flags: List[str]
    severity: FraudSeverity
    timestamp: str
    account_number: str
    amount: float
    description: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary"""
        result = asdict(self)
        result["severity"] = self.severity.value
        return result
    
    def to_json(self) -> str:
        """Convert to JSON string"""
        return json.dumps(self.to_dict())


# JSON Schema for validation
TRANSACTION_SCHEMA = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "type": "object",
    "required": [
        "transaction_id", "bank_id", "account_number", "transaction_type",
        "amount", "currency", "timestamp", "counterparty_account"
    ],
    "properties": {
        "transaction_id": {
            "type": "string",
            "pattern": "^[A-Za-z0-9-]{16,64}$",
            "maxLength": 64
        },
        "bank_id": {
            "type": "string",
            "pattern": "^B[0-9]{3}$"
        },
        "account_number": {
            "type": "string",
            "maxLength": 34
        },
        "transaction_type": {
            "type": "string",
            "enum": ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "FEE", "INTEREST", "REVERSAL"]
        },
        "amount": {
            "type": "number",
            "minimum": 0.01,
            "exclusiveMinimum": 0
        },
        "currency": {
            "type": "string",
            "pattern": "^[A-Z]{3}$"
        },
        "timestamp": {
            "type": "string",
            "format": "date-time"
        },
        "counterparty_account": {
            "type": "string",
            "maxLength": 34
        },
        "counterparty_bank": {
            "type": "string",
            "pattern": "^B[0-9]{3}$"
        },
        "description": {
            "type": "string",
            "maxLength": 255
        },
        "reference_id": {
            "type": "string",
            "maxLength": 64
        }
    }
}