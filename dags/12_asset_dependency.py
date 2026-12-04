from airflow.sdk import asset
import os
import pendulum
from assets_11 import fetch_data

FILE_PATH = "/opt/airflow/data/data_process.txt"

@asset(
    schedule=fetch_data,
    uri="file:///opt/airflow/data/data_process.txt",
    name="proc_data"
)
def process_data():

    os.makedirs(os.path.dirname(FILE_PATH), exist_ok=True)

    with open(FILE_PATH, "w") as f:
        f.write(
            f"Data processed on {pendulum.now('Asia/Kolkata')}"
        )

    print(f"Data successfully processed to {FILE_PATH}")