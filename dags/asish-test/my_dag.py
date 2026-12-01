from __future__ import annotations

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def hello() -> None:
    print("Hello from asish-test/my_dag.py")


with DAG(
    dag_id="my_dag",
    description="Simple test DAG for asish-test",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["asish-test"],
) as dag:
    PythonOperator(
        task_id="hello",
        python_callable=hello,
    ) >> BashOperator(
        task_id="echo",
        bash_command='echo "my_dag completed"',
    )