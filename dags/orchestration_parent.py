from airflow.sdk import dag, task
from first_orchestrator_dag_1 import first_orchestrator_dag
from second_orchestrator_dag_2 import second_orchestrator_dag


@dag
def dag_orchestrate_parent():

    @task
    def first_orchestrator_task():
        first_orchestrator_dag()

    @task
    def second_orchestrator_task():
        second_orchestrator_dag()

    first_task = first_orchestrator_task()
    second_task = second_orchestrator_task()

    first_task >> second_task


dag_orchestrate_parent()
