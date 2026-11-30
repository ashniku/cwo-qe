import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1), catchup=False, tags=["custom-image"])
def custom_image_check():
    @task
    def moo():
        import cowsay
        print(cowsay.get_output_string("cow", "custom image works"))

    moo()


custom_image_check()
