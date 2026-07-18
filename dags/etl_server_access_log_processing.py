"""Practice DAG: download and process a web-server access log."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

DATA_DIR = Path("/opt/airflow/data")
INPUT_FILE = DATA_DIR / "web-server-access-log.txt"
EXTRACTED_FILE = DATA_DIR / "access-log-extracted.txt"
TRANSFORMED_FILE = DATA_DIR / "access-log-transformed.txt"
OUTPUT_FILE = DATA_DIR / "capitalized.txt"
SOURCE_URL = (
    "https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/"
    "IBM-DB0250EN-SkillsNetwork/labs/Apache%20Airflow/"
    "Build%20a%20DAG%20using%20Airflow/web-server-access-log.txt"
)


def download_file() -> None:
    """Download the source access-log file in streaming mode."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with requests.get(SOURCE_URL, stream=True, timeout=60) as response:
        response.raise_for_status()
        with INPUT_FILE.open("wb") as outfile:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    outfile.write(chunk)


def extract() -> None:
    """Extract timestamp and visitor ID from hash-delimited log records."""
    with INPUT_FILE.open("r", encoding="utf-8") as infile, EXTRACTED_FILE.open(
        "w", encoding="utf-8"
    ) as outfile:
        for line in infile:
            fields = line.rstrip("\n").split("#")
            if len(fields) >= 4:
                outfile.write(f"{fields[0]}#{fields[3]}\n")


def transform() -> None:
    """Capitalize the extracted records, including each visitor ID."""
    with EXTRACTED_FILE.open("r", encoding="utf-8") as infile, TRANSFORMED_FILE.open(
        "w", encoding="utf-8"
    ) as outfile:
        for line in infile:
            outfile.write(line.upper())


def load() -> None:
    """Load transformed records into capitalized.txt."""
    OUTPUT_FILE.write_text(TRANSFORMED_FILE.read_text(encoding="utf-8"), encoding="utf-8")


def check() -> None:
    """Print final records to the Airflow task log."""
    print(OUTPUT_FILE.read_text(encoding="utf-8"))


DEFAULT_ARGS = {
    "owner": "portfolio-user",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="etl-server-logs-dag",
    default_args=DEFAULT_ARGS,
    description="Download and process server access logs with PythonOperator",
    start_date=datetime(2024, 1, 1),
    schedule=timedelta(days=1),
    catchup=False,
    tags=["pythonoperator", "etl", "practice"],
) as dag:
    download = PythonOperator(task_id="download", python_callable=download_file)
    execute_extract = PythonOperator(task_id="extract", python_callable=extract)
    execute_transform = PythonOperator(task_id="transform", python_callable=transform)
    execute_load = PythonOperator(task_id="load", python_callable=load)
    execute_check = PythonOperator(task_id="check", python_callable=check)

    download >> execute_extract >> execute_transform >> execute_load >> execute_check
