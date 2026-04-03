# great_expectations/bank_validator.py
"""
Great Expectations Data Quality Framework for Bank Pipeline
"""

import great_expectations as gx
from great_expectations.core.expectation_suite import ExpectationSuite
from great_expectations.checkpoint import Checkpoint
from datetime import datetime, timedelta
import pandas as pd
import snowflake.connector
import logging
import json
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class BankDataValidator:
    """Great Expectations validation for bank transaction data"""
    
    def __init__(self, snowflake_config: dict):
        self.context = gx.get_context()
        self.snowflake_config = snowflake_config
        self.snowflake_conn = snowflake.connector.connect(**snowflake_config)
        
    def create_expectation_suite(self) -> ExpectationSuite:
        """Create comprehensive expectation suite for transactions"""
        
        suite = ExpectationSuite(
            expectation_suite_name="bank_transaction_expectations"
        )
        
        # ========== Completeness Expectations ==========
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="transaction_id"
            )
        )
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="bank_id"
            )
        )
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="amount_usd"
            )
        )
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="event_time"
            )
        )
        
        # ========== Range Expectations ==========
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="amount_usd",
                min_value=0,
                max_value=1_000_000,
                description="Amount should be positive and under $1M"
            )
        )
        
        # ========== Categorical Expectations ==========
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeInSet(
                column="transaction_type",
                value_set=["DEPOSIT", "WITHDRAWAL", "TRANSFER", "PAYMENT", "CREDIT"],
                description="Transaction type must be valid"
            )
        )
        
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeInSet(
                column="risk_level",
                value_set=["LOW", "MEDIUM", "HIGH", "CRITICAL"],
                description="Risk level must be one of defined levels"
            )
        )
        
        # ========== Uniqueness Expectations ==========
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeUnique(
                column="transaction_id",
                description="Transaction IDs must be unique"
            )
        )
        
        # ========== Referential Integrity ==========
        # Note: This would require a separate validation step
        
        # ========== Latency Expectations ==========
        suite.add_expectation(
            gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                column_A="event_time",
                column_B="processing_time",
                strictly=False,
                description="Event time should be before processing time"
            )
        )
        
        # ========== Volume Expectations ==========
        suite.add_expectation(
            gx.expectations.ExpectTableRowCountToBeBetween(
                min_value=1000,
                max_value=10_000_000,
                description="Transaction volume should be within expected range"
            )
        )
        
        # ========== Pattern Matching ==========
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToMatchRegex(
                column="transaction_id",
                regex=r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$',
                description="Transaction ID must be valid UUID format"
            )
        )
        
        self.context.add_expectation_suite(suite)
        logger.info("Created expectation suite: bank_transaction_expectations")
        return suite
    
    def validate_transactions_fact(self, date_filter: str = None) -> dict:
        """
        Validate transactions_fact table
        """
        # Build query
        query = "SELECT * FROM BANK_DATA.MART.TRANSACTIONS_FACT"
        if date_filter:
            query += f" WHERE DATE(event_time) = '{date_filter}'"
        query += " LIMIT 100000"
        
        # Execute query
        df = pd.read_sql(query, self.snowflake_conn)
        
        # Create batch
        data_source = self.context.sources.add_or_update_pandas(
            name="transactions_fact_source"
        )
        data_asset = data_source.add_dataframe_asset(
            name="transactions_fact_asset",
            dataframe=df
        )
        batch = data_asset.get_batch()
        
        # Run validation
        results = batch.validate(
            expectation_suite_name="bank_transaction_expectations"
        )
        
        # Log results
        self._log_validation_results(results)
        
        # Store results
        self._store_validation_results("TRANSACTIONS_FACT", results, date_filter)
        
        return results
    
    def validate_bank_dim(self) -> dict:
        """
        Validate bank_dim table
        """
        query = "SELECT * FROM BANK_DATA.MART.BANK_DIM"
        df = pd.read_sql(query, self.snowflake_conn)
        
        data_source = self.context.sources.add_or_update_pandas(
            name="bank_dim_source"
        )
        data_asset = data_source.add_dataframe_asset(
            name="bank_dim_asset",
            dataframe=df
        )
        batch = data_asset.get_batch()
        
        # Create dimension-specific expectations
        dim_suite = ExpectationSuite(expectation_suite_name="bank_dim_expectations")
        dim_suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(column="bank_id")
        )
        dim_suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeInSet(
                column="risk_tier",
                value_set=["Low", "Medium", "High"]
            )
        )
        dim_suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(column="bank_name")
        )
        
        results = batch.validate(expectation_suite_name="bank_dim_expectations")
        self._log_validation_results(results)
        self._store_validation_results("BANK_DIM", results)
        
        return results
    
    def run_quality_checks(self) -> dict:
        """
        Run comprehensive quality checks
        """
        cursor = self.snowflake_conn.cursor()
        
        results = {
            "timestamp": datetime.utcnow().isoformat(),
            "checks": {}
        }
        
        # 1. Validate record counts per bank
        cursor.execute("""
            SELECT 
                bank_id,
                COUNT(*) as transaction_count,
                DATE(event_time) as date
            FROM BANK_DATA.MART.TRANSACTIONS_FACT
            WHERE event_time > DATEADD(hour, -1, CURRENT_TIMESTAMP())
            GROUP BY bank_id, DATE(event_time)
        """)
        
        for row in cursor.fetchall():
            results["checks"][f"record_count_{row[0]}"] = {
                "status": "PASS" if row[1] > 0 else "FAIL",
                "count": row[1]
            }
        
        # 2. Validate latency (P95 under 3 minutes)
        cursor.execute("""
            SELECT 
                PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_seconds) as p95_latency
            FROM BANK_DATA.MART.TRANSACTIONS_FACT
            WHERE event_time > DATEADD(hour, -1, CURRENT_TIMESTAMP())
        """)
        
        p95_latency = cursor.fetchone()[0] or 0
        results["checks"]["latency_p95"] = {
            "status": "PASS" if p95_latency < 180 else "FAIL",
            "value": p95_latency,
            "threshold": 180
        }
        
        # 3. Validate data completeness
        cursor.execute("""
            SELECT 
                COUNT(*) as total_records,
                SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END) as null_transaction_id,
                SUM(CASE WHEN bank_id IS NULL THEN 1 ELSE 0 END) as null_bank_id,
                SUM(CASE WHEN amount_usd IS NULL THEN 1 ELSE 0 END) as null_amount
            FROM BANK_DATA.MART.TRANSACTIONS_FACT
            WHERE event_time > DATEADD(hour, -1, CURRENT_TIMESTAMP())
        """)
        
        row = cursor.fetchone()
        results["checks"]["completeness"] = {
            "status": "PASS" if row[1] == 0 and row[2] == 0 and row[3] == 0 else "FAIL",
            "null_transaction_ids": row[1],
            "null_bank_ids": row[2],
            "null_amounts": row[3]
        }
        
        cursor.close()
        
        return results
    
    def _log_validation_results(self, results: dict):
        """Log validation results"""
        success = results["success"]
        stats = results["statistics"]
        
        logger.info(f"Validation: {'PASSED' if success else 'FAILED'}")
        logger.info(f"  Expectations evaluated: {stats['evaluated_expectations']}")
        logger.info(f"  Expectations successful: {stats['successful_expectations']}")
        logger.info(f"  Success rate: {stats['success_percent']:.2f}%")
        
        for expectation_result in results["results"]:
            if not expectation_result["success"]:
                logger.error(f"  Failed: {expectation_result['expectation_config']['expectation_type']}")
    
    def _store_validation_results(self, table_name: str, results: dict, date_filter: str = None):
        """Store validation results to Snowflake"""
        cursor = self.snowflake_conn.cursor()
        
        validation_id = str(uuid.uuid4())
        cursor.execute("""
            INSERT INTO BANK_DATA.OPS.VALIDATION_RESULTS
            (validation_id, table_name, validation_date, validation_timestamp, 
             success, success_rate, expectations_evaluated, expectations_successful, 
             results_json, filter_date)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            validation_id,
            table_name,
            datetime.utcnow().date(),
            datetime.utcnow(),
            results["success"],
            results["statistics"]["success_percent"],
            results["statistics"]["evaluated_expectations"],
            results["statistics"]["successful_expectations"],
            json.dumps(results),
            date_filter
        ))
        
        self.snowflake_conn.commit()
        cursor.close()
    
    def generate_data_docs(self) -> str:
        """Generate and publish Great Expectations data documentation"""
        self.context.build_data_docs()
        docs_url = self.context.get_docs_sites_url()
        logger.info(f"Data docs generated: {docs_url}")
        return docs_url
    
    def close(self):
        """Close connections"""
        self.snowflake_conn.close()

# Airflow task wrapper
def run_quality_validation_task(**context):
    """Airflow task to run quality validation"""
    validator = BankDataValidator({
        'account': Variable.get("snowflake_account"),
        'user': Variable.get("snowflake_user"),
        'password': Variable.get("snowflake_password"),
        'database': 'BANK_DATA',
        'schema': 'MART'
    })
    
    # Create expectations if not exists
    try:
        validator.context.get_expectation_suite("bank_transaction_expectations")
    except:
        validator.create_expectation_suite()
    
    # Run validations
    fact_results = validator.validate_transactions_fact()
    dim_results = validator.validate_bank_dim()
    
    # Run comprehensive checks
    quality_results = validator.run_quality_checks()
    
    # Generate data docs
    docs_url = validator.generate_data_docs()
    
    # Push to XCom
    context['ti'].xcom_push(key='validation_results', value={
        'fact_success': fact_results["success"],
        'dim_success': dim_results["success"],
        'quality_checks': quality_results,
        'docs_url': docs_url,
        'quality_score': quality_results['checks'].get('completeness', {}).get('status', 'UNKNOWN')
    })
    
    validator.close()
    
    if not fact_results["success"] or not dim_results["success"]:
        raise AirflowException("Quality validation failed")
    
    return True