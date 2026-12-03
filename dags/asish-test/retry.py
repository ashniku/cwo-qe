from datetime import datetime, timedelta
import random
from airflow.sdk import DAG, task

# 1. DAG-level retry defaults (applied to all tasks unless overridden)
default_args = {
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,      # Doubles delay on each retry (2m -> 4m -> 8m)
    "max_retry_delay": timedelta(minutes=15), # Caps the maximum wait time
}

with DAG(
    dag_id="retry_mechanism_example",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["retry_example"],
) as dag:

    # Uses default_args (3 retries with exponential backoff)
    @task
    def fetch_data():
        if random.random() < 0.7:
            raise ValueError("Temporary network glitch — triggering retry!")
        return {"status": "success"}

    # 2. Task-level override (custom retries and fixed delay for this task only)
    @task(
        retries=5,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=False,
    )
    def process_data(payload: dict):
        print(f"Processing payload: {payload}")

    data = fetch_data()
    process_data(data)