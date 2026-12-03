from airflow.sdk import DAG , task , Variable
from dags.cai_cwo import dag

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
