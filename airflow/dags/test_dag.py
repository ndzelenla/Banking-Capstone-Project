"""
Simple test DAG to verify Airflow is working
"""
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id='test_dag',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:
    
    hello = BashOperator(
        task_id='hello',
        bash_command='echo "Hello from Airflow! Time: $(date)"',
    )
    
    world = BashOperator(
        task_id='world',
        bash_command='echo "World!"',
    )
    
    hello >> world
