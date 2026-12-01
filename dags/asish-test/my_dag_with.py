from airflow.sdk import dag, task, DAG
from pendulum import datetime

with DAG(
    dag_id="my_dag_with",
    schedule='@daily',
    start_date=datetime(2026, 1, 1),
    description="My DAG with",
    tags=["asish-test"],
    max_consecutive_failed_dag_runs=1,
) as dag:
    @task
    def hello():
        print("Hello from my_dag_with")

    hello()