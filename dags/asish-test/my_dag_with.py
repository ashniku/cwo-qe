from airflow.sdk import dag, task, DAG
from pendulum import datetime
from airflow.operators.python import PythonOperator
from airflow.providers.standard.operators.python import PythonOperator


with DAG(
    dag_id="my_dag_with",
    schedule='@daily',
    start_date=datetime(2026, 1, 1),
    description="My DAG with",
    tags=["asish-test"],
    max_consecutive_failed_dag_runs=1,
) as dag:
    @task
    def task_a():
        print("Task A")

    @task
    def task_b():
        print("Task B")

    @task
    def task_c():
        print("Task C")

    @task
    def task_d():
        print("Task D")

    task_a() >> task_b() >> [task_c() , task_d()]