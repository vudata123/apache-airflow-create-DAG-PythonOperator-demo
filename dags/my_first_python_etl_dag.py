"""Introductory PythonOperator ETL DAG based on the tutorial lab."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

DATA_DIR = Path("/opt/airflow/data")
INPUT_FILE = Path("/etc/passwd")
EXTRACTED_FILE = DATA_DIR / "passwd-extracted.txt"
TRANSFORMED_FILE = DATA_DIR / "passwd-transformed.csv"
OUTPUT_FILE = DATA_DIR / "data-for-analytics.csv"


def extract() -> None:
    """Extract username, user ID, and home directory from /etc/passwd."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with INPUT_FILE.open("r", encoding="utf-8") as infile, EXTRACTED_FILE.open(
        "w", encoding="utf-8"
    ) as outfile:
        for line in infile:
            fields = line.rstrip("\n").split(":")
            if len(fields) >= 6:
                outfile.write(f"{fields[0]}:{fields[2]}:{fields[5]}\n")


def transform() -> None:
    """Convert the extracted colon-delimited records to CSV format."""
    with EXTRACTED_FILE.open("r", encoding="utf-8") as infile, TRANSFORMED_FILE.open(
        "w", encoding="utf-8"
    ) as outfile:
        for line in infile:
            outfile.write(line.rstrip("\n").replace(":", ",") + "\n")


def load() -> None:
    """Load the transformed records into the final analytics file."""
    OUTPUT_FILE.write_text(TRANSFORMED_FILE.read_text(encoding="utf-8"), encoding="utf-8")


def check() -> None:
    """Print the final output so it can be reviewed in the Airflow task log."""
    print(OUTPUT_FILE.read_text(encoding="utf-8"))


DEFAULT_ARGS = {
    "owner": "portfolio-user",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="my-first-python-etl-dag",
    default_args=DEFAULT_ARGS,
    description="Extract, transform, load, and validate passwd data with PythonOperator",
    start_date=datetime(2024, 1, 1),
    schedule=timedelta(days=1),
    catchup=False,
    tags=["pythonoperator", "etl", "tutorial"],
) as dag:
    execute_extract = PythonOperator(task_id="extract", python_callable=extract)
    execute_transform = PythonOperator(task_id="transform", python_callable=transform)
    execute_load = PythonOperator(task_id="load", python_callable=load)
    execute_check = PythonOperator(task_id="check", python_callable=check)

    execute_extract >> execute_transform >> execute_load >> execute_check
