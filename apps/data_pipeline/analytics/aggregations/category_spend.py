"""Spend rolled up by category."""

from __future__ import annotations

from typing import Any


def refresh_category_spend() -> dict[str, Any]:
    """TODO: refresh agg_category_spend from fact + dimensions."""
    return {"table": "agg_category_spend", "rows": 0}
