from airflow.sdk import dag, task



@dag( 
    dag_id= "dag_versioning",
)
def dag_versioning():
    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task")

    @task.python
    def versioning_task():
        print("This is the updated version of the dag")

    # Defining task dependencies
    first = first_task()
    second = second_task()
    third = third_task()
    versioning = versioning_task()

    first >> second >> third >> versioning


# Instantiating the DAG
dag_versioning()