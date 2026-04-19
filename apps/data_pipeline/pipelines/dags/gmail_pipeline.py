"""
Gmail pipeline DAG — calls library entrypoints on the Airflow worker.

Mount this directory as Airflow ``dags``::

    ./apps/data_pipeline/pipelines/dags -> /opt/airflow/dags

Install the library in the worker image (isolated app venv)::

    uv sync --project apps/data_pipeline --frozen --extra analytics
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from apps.data_pipeline.analytics.service import run_analytics
from apps.data_pipeline.ingestion.service import run_ingestion
from apps.data_pipeline.processing.service import run_processing

default_args = {
    "owner": "data",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="gmail_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["gmail", "finmail"],
) as dag:
    ingest = PythonOperator(
        task_id="ingestion",
        python_callable=run_ingestion,
    )
    process = PythonOperator(
        task_id="processing",
        python_callable=run_processing,
    )
    analytics = PythonOperator(
        task_id="analytics",
        python_callable=run_analytics,
    )

    ingest >> process >> analytics
