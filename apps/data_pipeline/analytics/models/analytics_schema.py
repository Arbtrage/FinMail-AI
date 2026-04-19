"""Shapes for aggregated / serving-layer rows."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal


@dataclass
class MonthlySpendRow:
    user_id: str
    month: date
    total_amount: Decimal
    currency: str
