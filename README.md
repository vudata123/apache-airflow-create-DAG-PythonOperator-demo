# Apache Airflow PythonOperator ETL Demo

A portfolio-ready Apache Airflow project demonstrating how to build, schedule, and run ETL pipelines with `PythonOperator`.

## What It Demonstrates

- DAG creation and daily scheduling
- Python-based extract, transform, load, and validation tasks
- Explicit task dependencies in the Airflow graph
- Remote file download and server-log processing
- Reproducible local execution with Docker Compose

## DAGs

### `my-first-python-etl-dag`

Reads `/etc/passwd`, extracts selected fields, converts the records to CSV format, writes the final analytics file, and prints the result for validation.

`extract -> transform -> load -> check`

### `etl-server-logs-dag`

Downloads a web-server access log, extracts the timestamp and visitor ID, capitalizes the records, writes `capitalized.txt`, and validates the result.

`download -> extract -> transform -> load -> check`

## Project Structure

```text
apache-airflow-create-DAG-PythonOperator-demo/
├── dags/
│   ├── my_first_python_etl_dag.py
│   └── etl_server_access_log_processing.py
├── data/                     # Runtime outputs; generated files are ignored
├── tests/
├── .env.example
├── .gitignore
├── docker-compose.yml
├── requirements-dev.txt
└── README.md
```

## Run Locally

### Requirements

- Docker Desktop
- Docker Compose

### Start Airflow

```bash
cp .env.example .env

docker compose up -d
```

Open `http://localhost:8080` and sign in with the credentials from `.env` (default: `airflow` / `airflow`). Enable a DAG, trigger it, and inspect the Graph and Logs views.

Generated files appear in the local `data/` directory.

### Useful Commands

```bash
docker compose exec airflow airflow dags list
docker compose exec airflow airflow tasks list my-first-python-etl-dag
docker compose exec airflow airflow tasks list etl-server-logs-dag
docker compose exec airflow airflow dags list-import-errors
docker compose down
```

## Validation

Run the lightweight repository tests without installing Airflow:

```bash
python -m pip install -r requirements-dev.txt
pytest
```

## Learning Focus

This project preserves the tutorial's primary objective: using Apache Airflow `PythonOperator` tasks to orchestrate ordered Python ETL steps through the Airflow UI.
