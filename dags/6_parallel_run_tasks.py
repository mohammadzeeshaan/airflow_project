
from airflow.sdk import dag, task

@dag(
    dag_id="parallel_run_tasks",
)
def parallel_run_tasks():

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
    def fourth_task():
        print("This is the fourth task")

    @task.python
    def fifth_task():
        print("This is the fifth task")

    # Instantiate tasks
    first = first_task()
    second = second_task()
    third = third_task()
    fourth = fourth_task()
    fifth = fifth_task()

    # Define dependencies
    first >> [second, third, fourth] >> fifth


parallel_run_tasks()
