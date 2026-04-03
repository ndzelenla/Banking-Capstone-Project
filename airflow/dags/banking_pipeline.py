"""
Banking Pipeline DAG
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='banking_pipeline',
    default_args=default_args,
    description='Banking transaction pipeline',
    schedule_interval='@hourly',
    catchup=False,
    tags=['banking'],
) as dag:
    
    start = DummyOperator(task_id='start')
    
    run_models = BashOperator(
        task_id='run_dbt_models',
        bash_command='echo "Running dbt models..." && dbt run --project-dir /home/nsamm/Dbt_transformations',
    )
    
    run_tests = BashOperator(
        task_id='run_dbt_tests',
        bash_command='echo "Running dbt tests..." && dbt test --project-dir /home/nsamm/Dbt_transformations',
    )
    
    end = DummyOperator(task_id='end')
    
    start >> run_models >> run_tests >> end
