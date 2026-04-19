"""Bulk / upsert load into Postgres (implement with COPY or INSERT ... ON CONFLICT)."""

from __future__ import annotations

from typing import Any


def load_transactions(rows: list[dict[str, Any]]) -> int:
    """
    Insert or upsert structured transactions.

    Returns:
        Number of rows written (0 until DATABASE_URL and schema exist).
    """
    if not rows:
        return 0
    # TODO: use get_postgres_connection() and executemany / COPY
    return 0
