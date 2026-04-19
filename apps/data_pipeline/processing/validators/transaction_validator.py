"""Business rules for parsed rows before load."""

from __future__ import annotations

from decimal import Decimal
from typing import Any


def validate_transaction(row: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    amount = row.get("amount")
    if amount is None or (isinstance(amount, Decimal) and amount <= 0):
        errors.append("amount_missing_or_non_positive")
    if not row.get("merchant"):
        errors.append("merchant_required")
    return errors
