
from airflow.sdk import dag, task
from datetime import datetime
import pendulum
from datetime import timedelta
from airflow.timetables.trigger import DeltaTriggerTimetable

@dag(
    dag_id="scheduled_dag",
    # schedule="30 16 * * MON-FRI", # Cron format
    # schedule= '@daily', # Presents format
    schedule = DeltaTriggerTimetable(timedelta(days=3)), # Delta format
    start_date=pendulum.datetime(
    2026, 12, 4,
    tz="Asia/Kolkata"),
    end_date=pendulum.datetime(
        2026, 12, 6,
        tz="Asia/Kolkata"), # end_date is optional
    catchup=False
   )

def scheduled_dag():

    # TASK 1: EXTRACT DATA
    @task.python
    def extract_task(**kwargs):
        ti = kwargs['ti']

        print("Extracting data...")

        extracted_data_dict = {
            "api_extracted_data": [1, 2, 3],
            "db_extracted_data": [4, 5, 6],
            "s3_extracted_data": [7, 8, 9],
            "weekend_flag": "false"
        }

        # Push the complete dictionary into XCom
        ti.xcom_push(
            key='return_result',
            value=extracted_data_dict
        )

    # TASK 2: TRANSFORM API DATA
    @task.python
    def transform_task_api(**kwargs):
        ti = kwargs['ti']

        # Pull dictionary from extract_task
        extracted_data = ti.xcom_pull(
            task_ids='extract_task',
            key='return_result'
        )

        # Extract API data from dictionary
        api_extracted_data = extracted_data['api_extracted_data']

        print(f"Transforming API data: {api_extracted_data}")

        transformed_api_data = [i * 10 for i in api_extracted_data]

        ti.xcom_push(
            key='return_value',
            value=transformed_api_data
        )

    # TASK 3: TRANSFORM DATABASE DATA
    @task.python
    def transform_task_db(**kwargs):
        ti = kwargs['ti']

        extracted_data = ti.xcom_pull(
            task_ids='extract_task',
            key='return_result'
        )

        db_extracted_data = extracted_data['db_extracted_data']

        print(f"Transforming DB data: {db_extracted_data}")

        transformed_db_data = [i * 10 for i in db_extracted_data]

        ti.xcom_push(
            key='return_value',
            value=transformed_db_data
        )

    # TASK 4: TRANSFORM S3 DATA
    @task.python
    def transform_task_s3(**kwargs):
        ti = kwargs['ti']

        extracted_data = ti.xcom_pull(
            task_ids='extract_task',
            key='return_result'
        )

        s3_extracted_data = extracted_data['s3_extracted_data']

        print(f"Transforming S3 data: {s3_extracted_data}")

        transformed_s3_data = [i * 10 for i in s3_extracted_data]

        ti.xcom_push(
            key='return_value',
            value=transformed_s3_data
        )
    
    # Creating the Decider Node
    @task.branch
    def decider_task(**kwargs):
        ti = kwargs['ti']
        weekend_flag = ti.xcom_pull(task_ids='extract_task', key='return_result')['weekend_flag']
        if weekend_flag=="true":
            return 'no_load_task'
        else:
            return 'load_task'

    # TASK 5: LOAD DATA
    @task.bash
    def load_task(**kwargs):
        ti = kwargs['ti']

        # Pull transformed data from all three tasks
        api_data = ti.xcom_pull(
            task_ids='transform_task_api',
            key='return_value'
        )

        db_data = ti.xcom_pull(
            task_ids='transform_task_db',
            key='return_value'
        )

        s3_data = ti.xcom_pull(
            task_ids='transform_task_s3',
            key='return_value'
        )
        print("Loading data to destination...")
        return f"echo 'Loaded Data: API={api_data}, DB={db_data}, S3={s3_data}'"

    # Task 6 : No Load Data
    @task.bash
    def no_load_task(**kwargs):
        print("No load task on weekends...")
        return "echo 'No Laod Task Executed'"


    # DEFINE TASK DEPENDENCIES
    extraction = extract_task()
    api_data = transform_task_api()
    db_data = transform_task_db()
    s3_data = transform_task_s3()
    data_load = load_task()
    no_data_load = no_load_task()

    # Parallel execution followed by loading
    extraction >> [api_data, db_data, s3_data] >> decider_task() >> [data_load, no_data_load]

    pass

# INSTANTIATE DAG
scheduled_dag()
