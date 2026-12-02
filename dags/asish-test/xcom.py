from airflow.sdk import DAG, Context, task

with DAG(
    dag_id="xcom_dag",
    tags=["xcom_dag"],
) as dag:

    @task
    def task_a(**context: Context):
        fruits = ["apple", "banana", "mango", "guava"]
        context["ti"].xcom_push(key="fruits_list", value=fruits)

    @task
    def task_b(**context: Context):
        fruits = context["ti"].xcom_pull(task_ids="task_a", key="fruits_list")
        print(f"Task B received: {fruits}")
        for fruit in fruits:
            print(f"Processing {fruit}")

    task_a() >> task_b()