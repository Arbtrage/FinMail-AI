"""Airflow entrypoint: sync OLTP → DuckDB and refresh aggregate tables."""

from __future__ import annotations

from typing import Any

from apps.data_pipeline.analytics.aggregations.category_spend import refresh_category_spend
from apps.data_pipeline.analytics.aggregations.merchant_summary import refresh_merchant_summary
from apps.data_pipeline.analytics.aggregations.monthly_spend import refresh_monthly_spend
from apps.data_pipeline.analytics.sync.postgres_to_duckdb import sync_incremental
from apps.data_pipeline.common.logging import get_logger

_log = get_logger(__name__)


def run_analytics(**context: Any) -> dict[str, Any]:
    """
    Invoked from Airflow after processing has landed rows in Postgres.

    Typical order: incremental sync → rebuild/merge summary tables.
    """
    logical_date = context.get("logical_date") or context.get("data_interval_start")
    _log.info("run_analytics starting logical_date=%s", logical_date)

    sync_result = sync_incremental()
    monthly = refresh_monthly_spend()
    category = refresh_category_spend()
    merchant = refresh_merchant_summary()

    result = {
        "sync": sync_result,
        "monthly_spend": monthly,
        "category_spend": category,
        "merchant_summary": merchant,
        "status": "ok",
    }
    _log.info("run_analytics finished %s", result)
    return {"stage": "analytics", **result}
