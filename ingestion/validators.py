"""
JSON schema and business rule validators
"""

import json
import logging
from typing import Dict, Any, List, Tuple, Optional
from datetime import datetime, timedelta
from jsonschema import validate, ValidationError as JSONSchemaError

from .models import TRANSACTION_SCHEMA, RawTransaction, ValidationStatus

logger = logging.getLogger(__name__)


class TransactionValidator:
    """Validates banking transactions against schema and business rules"""
    
    VALID_CURRENCIES = {"USD", "EUR", "GBP", "JPY", "CHF", "CAD", "AUD", "INR"}
    MAX_TIMESTAMP_DRIFT_HOURS = 1  # Allow 1 hour drift
    
    def __init__(self, schema: Dict[str, Any] = None):
        """Initialize validator with schema"""
        self.schema = schema or TRANSACTION_SCHEMA
    
    def validate_schema(self, transaction_data: Dict[str, Any]) -> Tuple[bool, List[str]]:
        """
        Validate transaction against JSON schema
        
        Returns:
            Tuple of (is_valid, list of error messages)
        """
        errors = []
        try:
            validate(instance=transaction_data, schema=self.schema)
        except JSONSchemaError as e:
            errors.append(f"Schema validation failed: {e.message}")
            return False, errors
        
        return True, errors
    
    def validate_business_rules(self, transaction: RawTransaction) -> Tuple[bool, List[str]]:
        """
        Validate transaction against business rules
        
        Returns:
            Tuple of (is_valid, list of error messages)
        """
        errors = []
        
        # Rule 1: Positive amount (already in schema, but double-check)
        if transaction.amount <= 0:
            errors.append(f"Amount must be positive, got: {transaction.amount}")
        
        # Rule 2: Valid transaction type (already in enum)
        # This is handled by schema validation
        
        # Rule 3: Cross-bank transfer requires counterparty_bank
        if transaction.transaction_type == "TRANSFER":
            if not transaction.counterparty_bank:
                errors.append("Transfer requires counterparty_bank")
            elif transaction.counterparty_bank == transaction.bank_id:
                errors.append("Transfer to same bank should be internal transfer")
        
        # Rule 4: Timestamp within acceptable range
        try:
            trans_time = datetime.fromisoformat(transaction.timestamp.replace('Z', '+00:00'))
            now = datetime.now(trans_time.tzinfo)
            time_diff = abs((now - trans_time).total_seconds() / 3600)
            
            if time_diff > self.MAX_TIMESTAMP_DRIFT_HOURS:
                errors.append(
                    f"Timestamp drift too large: {time_diff:.2f} hours "
                    f"(max {self.MAX_TIMESTAMP_DRIFT_HOURS})"
                )
        except (ValueError, TypeError) as e:
            errors.append(f"Invalid timestamp format: {transaction.timestamp}")
        
        # Rule 5: Valid currency code
        if transaction.currency not in self.VALID_CURRENCIES:
            errors.append(f"Invalid currency code: {transaction.currency}")
        
        # Rule 6: Transaction ID format check (additional validation)
        if len(transaction.transaction_id) < 8:
            errors.append(f"Transaction ID too short: {transaction.transaction_id}")
        
        return len(errors) == 0, errors
    
    def validate_transaction(
        self, 
        transaction_data: Dict[str, Any]
    ) -> Tuple[ValidationStatus, Optional[RawTransaction], List[str]]:
        """
        Full validation of transaction
        
        Returns:
            Tuple of (validation_status, raw_transaction if valid, errors)
        """
        # Step 1: Schema validation
        schema_valid, schema_errors = self.validate_schema(transaction_data)
        
        if not schema_valid:
            return ValidationStatus.FAILED_SCHEMA, None, schema_errors
        
        # Step 2: Convert to RawTransaction
        try:
            raw_tx = RawTransaction.from_dict(transaction_data)
        except Exception as e:
            return ValidationStatus.FAILED_SCHEMA, None, [f"Failed to parse transaction: {e}"]
        
        # Step 3: Business rule validation
        business_valid, business_errors = self.validate_business_rules(raw_tx)
        
        if not business_valid:
            return ValidationStatus.FAILED_BUSINESS_RULES, None, business_errors
        
        # Transaction passed all validation
        return ValidationStatus.PASSED, raw_tx, []
    
    def validate_batch(
        self, 
        transactions: List[Dict[str, Any]]
    ) -> Tuple[List[RawTransaction], List[Dict[str, Any]]]:
        """
        Validate a batch of transactions
        
        Returns:
            Tuple of (valid_transactions, invalid_transactions_with_errors)
        """
        valid = []
        invalid = []
        
        for tx_data in transactions:
            status, raw_tx, errors = self.validate_transaction(tx_data)
            
            if status == ValidationStatus.PASSED and raw_tx:
                valid.append(raw_tx)
            else:
                invalid.append({
                    "transaction": tx_data,
                    "status": status.value,
                    "errors": errors
                })
        
        return valid, invalid