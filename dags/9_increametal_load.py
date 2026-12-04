
from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.interval import CronDataIntervalTimetable


@dag(
    dag_id="incremental_load_dag",
    schedule=CronDataIntervalTimetable(
        "@daily",
        timezone="Asia/Kolkata"
    ),
    start_date=datetime(2026, 1, 26, tz="Asia/Kolkata"),
    end_date=datetime(2026, 1, 31, tz="Asia/Kolkata"),
    catchup=True
)
def incremental_load_dag():

    @task.python
    def incremental_data_fetch(**kwargs):

        date_interval_start = kwargs["data_interval_start"]
        data_interval_end = kwargs["data_interval_end"]

        print(
            f"Fetching data from {date_interval_start} "
            f"to {data_interval_end}"
        )

    @task.bash
    def incremental_data_process():
        return (
            "echo 'Processing incremental data from "
            "{{ data_interval_start }} to {{ data_interval_end }}'"
        )

    # Instantiate tasks
    fetch_task = incremental_data_fetch()
    process_task = incremental_data_process()

    # Define dependency
    fetch_task >> process_task


# Instantiate the DAG
incremental_load_dag()
