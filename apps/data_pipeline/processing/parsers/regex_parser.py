"""Regex-first extraction of amount / merchant / date from email bodies."""

from __future__ import annotations

import re
from datetime import date
from decimal import Decimal
from typing import Any


_AMOUNT_RE = re.compile(r"\$\s*([0-9]+(?:\.[0-9]{1,2})?)", re.IGNORECASE)
_MERCHANT_RE = re.compile(r"at\s+([^.\n]+?)\s+on", re.IGNORECASE)
_DATE_RE = re.compile(r"on\s+(\d{4}-\d{2}-\d{2})", re.IGNORECASE)


def parse_transaction_from_body(body: str) -> dict[str, Any]:
    """
    Return a dict compatible with :class:`~apps.data_pipeline.processing.models.transaction_schema.TransactionRow`.
    """
    amount_m = _AMOUNT_RE.search(body)
    merchant_m = _MERCHANT_RE.search(body)
    date_m = _DATE_RE.search(body)
    amount = Decimal(amount_m.group(1)) if amount_m else Decimal("0")
    merchant = merchant_m.group(1).strip() if merchant_m else "unknown"
    parsed_date: date | None = None
    if date_m:
        parsed_date = date.fromisoformat(date_m.group(1))
    return {
        "amount": amount,
        "currency": "USD",
        "merchant": merchant,
        "txn_date": parsed_date,
        "raw_snippet": body[:500],
    }
