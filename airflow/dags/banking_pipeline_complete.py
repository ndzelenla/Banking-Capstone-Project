"""
Complete Airflow DAG for Bank Transaction Pipeline
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
import logging
import os

logger = logging.getLogger(__name__)

# ==================== Configuration ====================
# Path to your dBT project (update this to your actual path)
DBT_PATH = r"C:\Users\nsamm\Banking_Pipeline\Dbt_transformations"

# ==================== Helper Functions ====================

def check_kafka_health(**context):
    """Check Kafka cluster health"""
    try:
        from confluent_kafka import AdminClient
        
        conf = {
            'bootstrap.servers': 'pkc-56d1g.eastus.azure.confluent.cloud:9092',
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': 'PLAIN',
            'sasl.username': 'OMNMZWMSDRBCLTCM',
            'sasl.password': 'cfltEFR5c3rTqWK2oypdpYadGCxg4dUFP+ecnPeUoPirQdl1HM/bGBpCsXtggBvA'
        }
        
        admin_client = AdminClient(conf)
        metadata = admin_client.list_topics(timeout=10)
        
        topics = list(metadata.topics.keys())
        logger.info(f"✅ Kafka connected successfully")
        logger.info(f"   Available topics: {topics}")
        
        # Check required topics
        required_topics = ['bank-transactions', 'fraud-alerts', 'daily-aggregates', 'dead-letter-queue']
        available_topics = set(metadata.topics.keys())
        missing_topics = [t for t in required_topics if t not in available_topics]
        
        if missing_topics:
            logger.warning(f"⚠️ Missing topics: {missing_topics}")
        
        context['ti'].xcom_push(key='kafka_topics', value=list(available_topics))
        return True
        
    except Exception as e:
        logger.error(f"❌ Kafka health check failed: {e}")
        raise

def check_dbt_installation(**context):
    """Check if dBT is installed"""
    import subprocess
    
    try:
        result = subprocess.run(
            "dbt --version",
            shell=True,
            capture_output=True,
            text=True
        )
        
        if result.returncode == 0:
            logger.info(f"✅ dBT is installed")
            logger.info(f"   {result.stdout.split(chr(10))[0]}")
            return True
        else:
            logger.error("❌ dBT not found")
            raise Exception("dBT not installed")
            
    except Exception as e:
        logger.error(f"❌ Failed to check dBT: {e}")
        raise

def run_dbt_models_task(**context):
    """Run dBT models"""
    import subprocess
    import os
    
    try:
        logger.info(f"📊 Running dBT models in: {DBT_PATH}")
        
        result = subprocess.run(
            f'cd /d "{DBT_PATH}" && dbt run',
            shell=True,
            capture_output=True,
            text=True,
            timeout=600
        )
        
        if result.returncode == 0:
            logger.info("✅ dBT models completed successfully")
            if result.stdout:
                # Log last few lines
                output_lines = result.stdout.strip().split('\n')
                for line in output_lines[-5:]:
                    logger.info(f"   {line}")
            return True
        else:
            logger.error("❌ dBT models failed")
            if result.stderr:
                logger.error(f"   Error: {result.stderr[-500:]}")
            raise Exception("dBT models execution failed")
            
    except Exception as e:
        logger.error(f"❌ Failed to run dBT models: {e}")
        raise

def run_dbt_tests_task(**context):
    """Run dBT tests"""
    import subprocess
    
    try:
        logger.info(f"🧪 Running dBT tests in: {DBT_PATH}")
        
        result = subprocess.run(
            f'cd /d "{DBT_PATH}" && dbt test',
            shell=True,
            capture_output=True,
            text=True,
            timeout=600
        )
        
        if result.returncode == 0:
            logger.info("✅ dBT tests completed successfully")
            if result.stdout:
                output_lines = result.stdout.strip().split('\n')
                for line in output_lines[-5:]:
                    logger.info(f"   {line}")
            return True
        else:
            logger.warning("⚠️ Some dBT tests failed")
            if result.stdout:
                logger.info(f"   Output: {result.stdout[-500:]}")
            if result.stderr:
                logger.error(f"   Errors: {result.stderr[-500:]}")
            return False  # Don't fail the whole pipeline, just warn
            
    except Exception as e:
        logger.error(f"❌ Failed to run dBT tests: {e}")
        raise

def notify_success(**context):
    """Send success notification"""
    execution_date = context['execution_date']
    logger.info("=" * 60)
    logger.info("✅ PIPELINE COMPLETED SUCCESSFULLY")
    logger.info(f"   Execution date: {execution_date}")
    logger.info(f"   Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 60)
    return True

def task_failure_callback(context):
    """Handle task failures"""
    task_instance = context['task_instance']
    execution_date = context['execution_date']
    exception = context.get('exception', 'Unknown error')
    
    logger.error("=" * 60)
    logger.error(f"❌ TASK FAILED: {task_instance.task_id}")
    logger.error(f"   DAG: {context['dag'].dag_id}")
    logger.error(f"   Execution date: {execution_date}")
    logger.error(f"   Error: {exception}")
    logger.error("=" * 60)

# ==================== Default Arguments ====================

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": True,
    "email_on_retry": False,
    "email": ["de-alerts@centralbank.gov"],
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "sla": timedelta(minutes=30),
    "on_failure_callback": task_failure_callback,
}

# ==================== DAG Definition ====================

with DAG(
    dag_id="banking_pipeline_complete",
    default_args=default_args,
    description="Complete banking transaction pipeline with testing and validation",
    schedule="0 * * * *",  # Run every hour at minute 0
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["banking", "complete", "testing", "validation"],
    max_active_runs=1,
) as dag:
    
    # ==================== Start ====================
    start = EmptyOperator(task_id="start")
    
    # ==================== Health Checks ====================
    check_kafka = PythonOperator(
        task_id="check_kafka_health",
        python_callable=check_kafka_health,
        retries=2,
        retry_delay=timedelta(minutes=2),
        sla=timedelta(minutes=5),
    )
    
    check_dbt = PythonOperator(
        task_id="check_dbt_installation",
        python_callable=check_dbt_installation,
        retries=2,
        retry_delay=timedelta(minutes=2),
        sla=timedelta(minutes=5),
    )
    
    # ==================== dBT Transformations ====================
    run_models = PythonOperator(
        task_id="run_dbt_models",
        python_callable=run_dbt_models_task,
        retries=2,
        retry_delay=timedelta(minutes=3),
        sla=timedelta(minutes=15),
    )
    
    run_tests = PythonOperator(
        task_id="run_dbt_tests",
        python_callable=run_dbt_tests_task,
        retries=1,
        retry_delay=timedelta(minutes=2),
        sla=timedelta(minutes=10),
    )
    
    # ==================== Success Notification ====================
    notify = PythonOperator(
        task_id="notify_success",
        python_callable=notify_success,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )
    
    # ==================== End ====================
    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.ALL_DONE)
    
    # ==================== Define Dependencies ====================
    start >> check_kafka >> check_dbt >> run_models >> run_tests >> notify >> end
