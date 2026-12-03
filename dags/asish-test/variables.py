from datetime import datetime
from airflow.sdk import DAG, task, Variable

with DAG(
    dag_id="variables",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    @task
    def print_variables():
        print(Variable.get("api"))

    print_variables()