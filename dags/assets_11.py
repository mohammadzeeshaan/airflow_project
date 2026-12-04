from airflow.sdk import asset
import os
import pendulum

FILE_PATH = "/opt/airflow/data/data_extract.txt"

@asset(
    schedule="@daily",
    uri="file:///opt/airflow/data/data_extract.txt",
    name="fetch_data"
)
def fetch_data():

    os.makedirs(os.path.dirname(FILE_PATH), exist_ok=True)

    with open(FILE_PATH, "w") as f:
        f.write(
            f"Data fetched on {pendulum.now('Asia/Kolkata')}"
        )

    print(f"Data successfully written to {FILE_PATH}")