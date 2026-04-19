"""Structured transaction shape post-parse."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any


@dataclass
class TransactionRow:
    email_id: str
    user_id: str
    amount: Decimal
    currency: str
    merchant: str
    category: str
    txn_date: date | None
    raw_json: dict[str, Any]
