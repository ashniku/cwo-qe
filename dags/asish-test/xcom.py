from airflow.sdk import dag, task, DAG , Context    
from pendulum import datetime
from airflow.operators.python import PythonOperator
from airflow.providers.standard.operators.python import PythonOperator

with DAG(
    dag_id="xcom_dag",
    
    tags=["xcom_dag"],
) as dag:
    @task
    def task_a(**context: Context):
        val = 42
        context['ti'].xcom_push(key="task_a_result", value=val)

    @task
    def task_b(**context: Context):
        val = context['ti'].xcom_pull(task_ids="task_a",key="task_a_result")
        print(f"Task B received: {val}")

    task_a() >> task_b()