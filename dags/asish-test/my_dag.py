from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime


def hello() -> None:
    print("Hello from my_dag")


with DAG(
    dag_id="my_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["asish-test"],
) as dag:
    PythonOperator(
        task_id="hello",
        python_callable=hello,
    )