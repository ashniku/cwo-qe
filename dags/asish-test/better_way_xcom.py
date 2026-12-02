from airflow.sdk import DAG, Context, task

with DAG(
    dag_id="xcom_dag",
    tags=["xcom_dag"],
) as dag:

    @task
    def task_a():
        fruits = ["apple", "banana", "mango", "guava"]
        return fruits

    @task
    def task_b(fruits: list):
        print(f"Task B received: {fruits}")
        for fruit in fruits:
            print(f"Processing {fruit}")
    

    fruits = task_a()
    task_b(fruits)
  