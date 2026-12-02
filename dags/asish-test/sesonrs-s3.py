from datetime import datetime
from airflow.sdk import DAG, task
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

with DAG(
    dag_id="sensor-s3",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    tags=["aws"],
) as dag:

    wait_for_file = S3KeySensor(
        task_id="wait_for_file",
        aws_conn_id="aws_s3",
        bucket_key="s3://airflow-asish/data_*",
        wildcard_match=True,
    )

    @task
    def process_file():
        print("File detected in S3, proceeding with processing...")

    wait_for_file >> process_file()