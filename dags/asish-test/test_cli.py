from airflow.sdk import dag, task
from airflow.exceptions import AirflowException
from datetime import datetime

@dag(start_date=datetime(2025, 1, 1), schedule=None, catchup=False)
def cli():

    @task
    def my_task(val):
        print(val)
        return 42

    my_task(80)
cli()