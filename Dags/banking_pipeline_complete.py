"""
Complete Airflow DAG for Bank Transaction Pipeline
Includes health checks, streaming, transformations, testing, and reporting
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.slack.operators.slack import SlackWebhookOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.exceptions import AirflowException
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable
import logging
import json
import requests
import os
import sys
from pathlib import Path

logger = logging.getLogger(__name__)

# ==================== Configuration ====================
KAFKA_BOOTSTRAP_SERVERS = Variable.get("kafka_bootstrap_servers", "pkc-56d1g.eastus.azure.confluent.cloud:9092")
KAFKA_CONSUMER_GROUP = "banking-pipeline-consumer"
SNOWFLAKE_CONN_ID = "snowflake_default"
SPARK_CONN_ID = "spark_default"
STORAGE_PATH = Variable.get("storage_path", "/tmp/curated")
DBT_PROJECT_PATH = Variable.get("dbt_project_path", "/opt/airflow/dbt")
SLACK_WEBHOOK = Variable.get("slack_webhook_url", "")

# Confluent Cloud credentials
CONFLUENT_API_KEY = Variable.get("confluent_api_key")
CONFLUENT_API_SECRET = Variable.get("confluent_api_secret")

# ==================== Helper Functions ====================

def check_kafka_health(**context):
    """Check Kafka cluster health and topic availability"""
    try:
        from confluent_kafka import AdminClient, KafkaError
        
        # Configure admin client
        conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': 'PLAIN',
            'sasl.username': CONFLUENT_API_KEY,
            'sasl.password': CONFLUENT_API_SECRET
        }
        
        admin_client = AdminClient(conf)
        
        # Check cluster metadata
        metadata = admin_client.list_topics(timeout=10)
        logger.info(f"Kafka cluster metadata retrieved successfully")
        logger.info(f"Available topics: {list(metadata.topics.keys())}")
        
        # Check required topics
        required_topics = ['bank-transactions', 'fraud-alerts', 'daily-aggregates', 'dead-letter-queue']
        available_topics = set(metadata.topics.keys())
        
        missing_topics = [t for t in required_topics if t not in available_topics]
        if missing_topics:
            raise AirflowException(f"Missing required topics: {missing_topics}")
        
        logger.info(f"✓ All required topics available")
        
        # Push metadata to XCom
        context['ti'].xcom_push(key='kafka_topics', value=list(available_topics))
        return "healthy"
        
    except Exception as e:
        logger.error(f"Kafka health check failed: {e}")
        raise AirflowException(f"Kafka health check failed: {e}")

def check_kafka_consumer_lag(**context):
    """Check Kafka consumer lag for the Spark consumer group"""
    try:
        from confluent_kafka import Consumer, KafkaError, TopicPartition
        
        # Configure consumer
        conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': 'PLAIN',
            'sasl.username': CONFLUENT_API_KEY,
            'sasl.password': CONFLUENT_API_SECRET,
            'group.id': KAFKA_CONSUMER_GROUP,
            'enable.auto.commit': False
        }
        
        consumer = Consumer(conf)
        
        # Get metadata for topics
        metadata = consumer.list_topics()
        
        topics_to_check = ['bank-transactions', 'fraud-alerts']
        total_lag = 0
        lag_details = {}
        
        for topic in topics_to_check:
            if topic not in metadata.topics:
                logger.warning(f"Topic {topic} not found")
                continue
                
            partitions = metadata.topics[topic].partitions
            topic_lag = 0
            
            for partition_id, partition in partitions.items():
                tp = TopicPartition(topic, partition_id)
                
                # Get current offset
                committed = consumer.committed([tp])
                current_offset = committed[0].offset if committed and committed[0] else 0
                
                # Get end offset
                low, high = consumer.get_watermark_offsets(tp)
                end_offset = high
                
                lag = end_offset - current_offset
                topic_lag += lag
                total_lag += lag
                
                logger.info(f"Topic {topic} partition {partition_id}: offset={current_offset}, end={end_offset}, lag={lag}")
            
            lag_details[topic] = topic_lag
            logger.info(f"Topic {topic} total lag: {topic_lag}")
        
        consumer.close()
        
        # Push lag info to XCom
        context['ti'].xcom_push(key='kafka_lag_total', value=total_lag)
        context['ti'].xcom_push(key='kafka_lag_details', value=lag_details)
        
        # Alert if lag is too high
        HIGH_LAG_THRESHOLD = 50000
        if total_lag > HIGH_LAG_THRESHOLD:
            logger.warning(f"⚠️ High Kafka lag detected: {total_lag}")
            send_slack_alert(
                "⚠️ High Kafka Lag",
                f"Total consumer lag: {total_lag} messages\nDetails: {lag_details}",
                "warning"
            )
        
        logger.info(f"✓ Kafka lag check completed. Total lag: {total_lag}")
        return total_lag
        
    except Exception as e:
        logger.error(f"Failed to check Kafka lag: {e}")
        raise AirflowException(f"Kafka lag check failed: {e}")

def wait_for_staging_data(**context):
    """Wait for data to appear in staging Parquet files"""
    import time
    
    staging_path = f"{STORAGE_PATH}/stg_transactions"
    max_retries = 12  # 1 hour with 5-minute intervals
    retry_count = 0
    
    while retry_count < max_retries:
        try:
            # Check if staging directory exists and has files
            if os.path.exists(staging_path):
                files = [f for f in os.listdir(staging_path) if f.endswith('.parquet')]
                if files:
                    # Get file modification times
                    recent_files = []
                    for file in files:
                        file_path = os.path.join(staging_path, file)
                        mtime = os.path.getmtime(file_path)
                        if mtime > (time.time() - 3600):  # Within last hour
                            recent_files.append(file)
                    
                    if recent_files:
                        logger.info(f"Found {len(recent_files)} recent staging files")
                        context['ti'].xcom_push(key='staging_file_count', value=len(recent_files))
                        context['ti'].xcom_push(key='staging_files', value=recent_files)
                        return True
            
            logger.info(f"No staging data found. Retry {retry_count + 1}/{max_retries}")
            retry_count += 1
            time.sleep(300)  # Wait 5 minutes
                
        except Exception as e:
            logger.error(f"Error checking staging data: {e}")
            retry_count += 1
            time.sleep(300)
    
    raise AirflowException("Timeout waiting for data to appear in staging")

def run_quality_validation_task(**context):
    """Run Great Expectations validation on the data"""
    try:
        from great_expectations.data_context import DataContext
        
        context_path = "/opt/airflow/great_expectations"
        data_context = DataContext(context_root_dir=context_path)
        
        # Get staging files
        staging_files = context['ti'].xcom_pull(task_ids='wait_for_staging_load', key='staging_files')
        
        if not staging_files:
            logger.warning("No staging files found for validation")
            context['ti'].xcom_push(key='quality_score', value=100)
            return "No data to validate"
        
        # Run validation
        results = data_context.run_checkpoint(
            checkpoint_name="banking_transactions_checkpoint",
            batch_request={
                "datasource_name": "parquet_datasource",
                "data_connector_name": "default_runtime_data_connector",
                "data_asset_name": "stg_transactions",
                "runtime_parameters": {
                    "path": f"{STORAGE_PATH}/stg_transactions/"
                }
            }
        )
        
        # Calculate quality score
        success_rate = results.success_percent
        context['ti'].xcom_push(key='quality_score', value=success_rate)
        context['ti'].xcom_push(key='validation_results', value=results.to_json_dict())
        
        logger.info(f"Quality validation completed. Score: {success_rate}%")
        
        if success_rate < 95:
            send_slack_alert(
                "⚠️ Quality Check Failed",
                f"Quality score: {success_rate}% (below 95% threshold)",
                "warning"
            )
        
        return results.success
        
    except Exception as e:
        logger.error(f"Quality validation failed: {e}")
        context['ti'].xcom_push(key='quality_score', value=0)
        raise

def run_pipeline_tests_task(**context):
    """Run comprehensive pipeline tests"""
    import subprocess
    
    try:
        test_path = "/opt/airflow/tests"
        test_results = []
        
        # Run Spark job tests
        spark_test = subprocess.run(
            ["pytest", f"{test_path}/test_spark_job.py", "-v"],
            capture_output=True,
            text=True
        )
        
        test_results.append({
            "test": "Spark Job",
            "passed": spark_test.returncode == 0,
            "output": spark_test.stdout[-500:]  # Last 500 chars
        })
        
        # Run dBT tests
        dbt_test = subprocess.run(
            ["dbt", "test", "--project-dir", DBT_PROJECT_PATH],
            capture_output=True,
            text=True
        )
        
        test_results.append({
            "test": "dBT Models",
            "passed": dbt_test.returncode == 0,
            "output": dbt_test.stdout[-500:]
        })
        
        # Run data quality tests
        quality_test = subprocess.run(
            ["pytest", f"{test_path}/test_data_quality.py", "-v"],
            capture_output=True,
            text=True
        )
        
        test_results.append({
            "test": "Data Quality",
            "passed": quality_test.returncode == 0,
            "output": quality_test.stdout[-500:]
        })
        
        # Push results to XCom
        all_passed = all(r['passed'] for r in test_results)
        context['ti'].xcom_push(key='test_results', value=test_results)
        context['ti'].xcom_push(key='all_tests_passed', value=all_passed)
        
        logger.info(f"Pipeline tests completed. All passed: {all_passed}")
        
        if not all_passed:
            send_slack_alert(
                "❌ Pipeline Tests Failed",
                f"Some tests failed. Check logs for details.",
                "danger"
            )
        
        return all_passed
        
    except Exception as e:
        logger.error(f"Pipeline tests failed: {e}")
        context['ti'].xcom_push(key='all_tests_passed', value=False)
        raise

def generate_reports_task(**context):
    """Generate reports from the processed data"""
    import pandas as pd
    
    try:
        # Read staged data
        stg_path = f"{STORAGE_PATH}/stg_transactions"
        if not os.path.exists(stg_path):
            logger.warning("No staging data found for report generation")
            return
        
        # Read Parquet files
        df = pd.read_parquet(stg_path)
        
        if df.empty:
            logger.warning("Empty DataFrame, skipping report generation")
            return
        
        # Generate metrics
        metrics = {
            "total_transactions": len(df),
            "total_volume_usd": df['amount_usd'].sum() if 'amount_usd' in df.columns else 0,
            "avg_transaction_value": df['amount_usd'].mean() if 'amount_usd' in df.columns else 0,
            "fraud_ratio": df['risk_flag'].mean() if 'risk_flag' in df.columns else 0,
            "unique_banks": df['bank_id'].nunique() if 'bank_id' in df.columns else 0,
            "timestamp": datetime.now().isoformat()
        }
        
        # Save metrics to JSON
        report_path = f"/tmp/reports/daily_metrics_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        os.makedirs("/tmp/reports", exist_ok=True)
        
        with open(report_path, 'w') as f:
            json.dump(metrics, f, indent=2)
        
        # Push to XCom
        context['ti'].xcom_push(key='daily_metrics', value=metrics)
        context['ti'].xcom_push(key='report_path', value=report_path)
        
        logger.info(f"Reports generated: {metrics}")
        
    except Exception as e:
        logger.error(f"Report generation failed: {e}")
        raise

def send_slack_alert(title, message, color="danger"):
    """Send Slack alert"""
    if not SLACK_WEBHOOK:
        logger.warning("No Slack webhook configured")
        return
    
    slack_data = {
        "attachments": [{
            "fallback": title,
            "color": color,
            "title": title,
            "text": message,
            "fields": [{
                "title": "Timestamp",
                "value": datetime.utcnow().isoformat(),
                "short": True
            }],
            "footer": "Airflow DAG: banking_pipeline_complete"
        }]
    }
    
    try:
        response = requests.post(SLACK_WEBHOOK, json=slack_data, timeout=10)
        if response.status_code != 200:
            logger.error(f"Failed to send Slack alert: {response.text}")
    except Exception as e:
        logger.error(f"Error sending Slack alert: {e}")

def task_failure_callback(context):
    """Callback function for task failures"""
    task_instance = context['task_instance']
    task_id = task_instance.task_id
    dag_id = context['dag'].dag_id
    execution_date = context['execution_date']
    exception = context.get('exception', 'Unknown error')
    
    error_message = f"""
    Task: {task_id}
    DAG: {dag_id}
    Execution Date: {execution_date}
    Error: {str(exception)}
    """
    
    send_slack_alert(f"❌ Task Failed: {task_id}", error_message, "danger")
    logger.error(error_message)

def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Callback function for SLA misses"""
    for task in task_list:
        sla_message = f"""
        SLA Miss for Task: {task.task_id}
        DAG: {task.dag_id}
        Expected completion within: {task.sla}
        """
        
        send_slack_alert(f"⏰ SLA Miss: {task.task_id}", sla_message, "warning")
        logger.warning(sla_message)

# ==================== Default Arguments ====================

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email_on_retry": False,
    "email": ["de-alerts@centralbank.gov"],
    "sla": timedelta(minutes=30),
    "on_failure_callback": task_failure_callback,
}

# ==================== DAG Definition ====================

with DAG(
    dag_id="banking_pipeline_complete",
    default_args=default_args,
    description="Complete banking transaction pipeline with testing and validation",
    schedule_interval="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["banking", "complete", "testing", "validation"],
    max_active_runs=1,
    sla_miss_callback=sla_miss_callback,
) as dag:
    
    # ==================== Start ====================
    start = DummyOperator(task_id="start")
    
    # ==================== Health Checks ====================
    check_kafka = PythonOperator(
        task_id="check_kafka_health",
        python_callable=check_kafka_health,
        retries=2,
        retry_delay=timedelta(minutes=2),
        sla=timedelta(minutes=5),
        provide_context=True,
    )
    
    check_kafka_lag = PythonOperator(
        task_id="check_kafka_consumer_lag",
        python_callable=check_kafka_consumer_lag,
        retries=3,
        retry_delay=timedelta(minutes=3),
        sla=timedelta(minutes=5),
        provide_context=True,
    )
    
    # ==================== Spark Streaming Job ====================
    spark_streaming = SparkSubmitOperator(
        task_id="spark_streaming_processor",
        application="/opt/spark/jobs/spark_streaming_processor.py",
        conn_id=SPARK_CONN_ID,
        name="bank_transaction_streaming",
        verbose=True,
        conf={
            "spark.sql.streaming.checkpointLocation": f"{STORAGE_PATH}/checkpoints",
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true"
        },
        application_args=[
            "--kafka-bootstrap", KAFKA_BOOTSTRAP_SERVERS,
            "--kafka-api-key", CONFLUENT_API_KEY,
            "--kafka-api-secret", CONFLUENT_API_SECRET,
            "--storage-path", STORAGE_PATH,
        ],
        sla=timedelta(minutes=15),
        retries=2,
    )
    
    # ==================== Wait for Data ====================
    wait_for_staging = PythonOperator(
        task_id="wait_for_staging_load",
        python_callable=wait_for_staging_data,
        sla=timedelta(minutes=30),
        retries=5,
        retry_delay=timedelta(minutes=5),
        provide_context=True,
    )
    
    # ==================== dbt Transformations ====================
    run_dbt_staging = BashOperator(
        task_id="run_dbt_staging_models",
        bash_command=f"""
        cd {DBT_PROJECT_PATH} && \
        dbt run --models stg_transactions stg_daily_aggregates stg_fraud_alerts --target prod
        """,
        sla=timedelta(minutes=10),
        retries=2,
    )
    
    run_dbt_marts = BashOperator(
        task_id="run_dbt_mart_models",
        bash_command=f"""
        cd {DBT_PROJECT_PATH} && \
        dbt run --models mrt_transactions_fact mrt_daily_transaction_summary mrt_bank_performance --target prod
        """,
        sla=timedelta(minutes=10),
        retries=2,
    )
    
    run_dbt_tests = BashOperator(
        task_id="run_dbt_tests",
        bash_command=f"""
        cd {DBT_PROJECT_PATH} && \
        dbt test --target prod
        """,
        retries=1,
    )
    
    # ==================== Quality Validation ====================
    run_quality_validation = PythonOperator(
        task_id="run_quality_validation",
        python_callable=run_quality_validation_task,
        provide_context=True,
        sla=timedelta(minutes=5),
    )
    
    # ==================== Pipeline Testing ====================
    run_pipeline_tests = PythonOperator(
        task_id="run_pipeline_tests",
        python_callable=run_pipeline_tests_task,
        provide_context=True,
        sla=timedelta(minutes=20),
    )
    
    # ==================== Report Generation ====================
    generate_reports = PythonOperator(
        task_id="generate_reports",
        python_callable=generate_reports_task,
        provide_context=True,
    )
    
    # ==================== Alerting ====================
    send_success_alert = SlackWebhookOperator(
        task_id="send_success_notification",
        slack_webhook_conn_id="slack_default",
        message=f"""
        ✅ *Pipeline Success: Banking Transaction Pipeline*
        
        *Date:* {{{{ ds }}}}
        *Status:* All tasks completed successfully
        
        *Metrics:*
        • Kafka Lag: {{{{ ti.xcom_pull(task_ids='check_kafka_consumer_lag', key='kafka_lag_total') }}}}
        • Staging Files: {{{{ ti.xcom_pull(task_ids='wait_for_staging_load', key='staging_file_count') }}}}
        • Quality Score: {{{{ ti.xcom_pull(task_ids='run_quality_validation', key='quality_score') }}}}%
        • Tests Passed: {{{{ ti.xcom_pull(task_ids='run_pipeline_tests', key='all_tests_passed') }}}}
        """,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )
    
    # ==================== Cleanup ====================
    cleanup = BashOperator(
        task_id="cleanup_old_files",
        bash_command=f"""
        # Clean old checkpoint files (keep last 7 days)
        find {STORAGE_PATH}/checkpoints -type f -mtime +7 -delete 2>/dev/null || true
        # Clean old staging files (keep last 3 days)
        find {STORAGE_PATH}/stg_transactions -type f -mtime +3 -delete 2>/dev/null || true
        # Clean old reports (keep last 30 days)
        find /tmp/reports -type f -mtime +30 -delete 2>/dev/null || true
        """,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    
    end = DummyOperator(task_id="end", trigger_rule=TriggerRule.ALL_DONE)
    
    # ==================== Define Dependencies ====================
    
    # Health checks before streaming
    start >> check_kafka >> check_kafka_lag >> spark_streaming
    
    # Streaming to staging
    spark_streaming >> wait_for_staging
    
    # Staging to dbt transformations
    wait_for_staging >> run_dbt_staging >> run_dbt_marts >> run_dbt_tests
    
    # After dbt, run validation and testing in parallel
    run_dbt_tests >> [run_quality_validation, run_pipeline_tests]
    
    # After validation, generate reports
    [run_quality_validation, run_pipeline_tests] >> generate_reports
    
    # Final notifications and cleanup
    generate_reports >> send_success_alert >> cleanup >> end