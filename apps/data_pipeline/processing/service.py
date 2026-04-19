"""Airflow entrypoint: parse raw emails, validate, load into OLTP."""

from __future__ import annotations

from typing import Any

from apps.data_pipeline.common.logging import get_logger
from apps.data_pipeline.processing.loaders.postgres_loader import load_transactions
from apps.data_pipeline.processing.parsers.regex_parser import parse_transaction_from_body
from apps.data_pipeline.processing.transformers.category_assigner import assign_category
from apps.data_pipeline.processing.transformers.merchant_normalizer import normalize_merchant
from apps.data_pipeline.processing.validators.transaction_validator import validate_transaction

_log = get_logger(__name__)


def run_processing(**context: Any) -> dict[str, Any]:
    """
    Invoked from Airflow after raw files exist.

    Wires parser → normalizer → category → validator → loader (stubs until DB exists).
    """
    logical_date = context.get("logical_date") or context.get("data_interval_start")
    _log.info("run_processing starting logical_date=%s", logical_date)

    # Example single-row path; replace with batch scan over raw_storage_path
    sample_body = "Your order of $42.50 at Example Co on 2026-01-15 was confirmed."
    parsed = parse_transaction_from_body(sample_body)
    parsed["merchant"] = normalize_merchant(parsed.get("merchant", ""))
    parsed["category"] = assign_category(parsed.get("merchant", ""))
    errors = validate_transaction(parsed)
    inserted = 0
    if not errors:
        inserted = load_transactions([parsed])

    result = {
        "rows_considered": 1,
        "rows_inserted": inserted,
        "validation_errors": len(errors),
        "status": "ok" if not errors else "validation_failed",
    }
    _log.info("run_processing finished %s", result)
    return {"stage": "processing", **result}
