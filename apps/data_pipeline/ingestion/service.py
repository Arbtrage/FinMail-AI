"""Airflow entrypoint: fetch Gmail messages and persist raw payloads."""

from __future__ import annotations

from typing import Any

from apps.data_pipeline.common.logging import get_logger
from apps.data_pipeline.ingestion.core.fetch_emails import fetch_new_emails

_log = get_logger(__name__)


def run_ingestion(**context: Any) -> dict[str, Any]:
    """
    Invoked from Airflow, e.g. ``PythonOperator(python_callable=run_ingestion)``.

    ``context`` is the Airflow context dict when provided by the operator.
    """
    logical_date = context.get("logical_date") or context.get("data_interval_start")
    _log.info("run_ingestion starting logical_date=%s", logical_date)
    result = fetch_new_emails(logical_date=logical_date)
    _log.info("run_ingestion finished %s", result)
    return {"stage": "ingestion", **result}
