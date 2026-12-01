from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime
import pendulum
# and use start_date=pendulum.datetime(2026, 1, 1, tz="UTC")

@dag(
    dag_id="daily_reports",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["daily_reports"],
)
def daily_reports():
    collect_data = BashOperator(
        task_id="collect_data",
        bash_command="echo 'Collecting data'",
    )
    generate_report = BashOperator(
        task_id="generate_report",
        bash_command="echo 'Generating report'",
    )
    send_report = BashOperator(
        task_id="send_report",
        bash_command="echo 'Sending report'",
    )

    collect_data >> generate_report >> send_report

daily_reports()