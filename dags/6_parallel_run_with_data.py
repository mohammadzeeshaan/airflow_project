
from airflow.sdk import dag, task


@dag(
    dag_id="parallel_run_with_data",
)
def parallel_run_with_data():

    # TASK 1: EXTRACT DATA
    @task.python
    def extract_task(**kwargs):
        ti = kwargs['ti']

        print("Extracting data...")

        extracted_data_dict = {
            "api_extracted_data": [1, 2, 3],
            "db_extracted_data": [4, 5, 6],
            "s3_extracted_data": [7, 8, 9]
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

    # DEFINE TASK DEPENDENCIES
    first = extract_task()

    second = transform_task_api()
    third = transform_task_db()
    fourth = transform_task_s3()

    fifth = load_task()

    # Parallel execution followed by loading
    first >> [second, third, fourth] >> fifth


# INSTANTIATE DAG
parallel_run_with_data()
