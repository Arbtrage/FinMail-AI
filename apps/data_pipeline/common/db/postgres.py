"""PostgreSQL connection helper (implement with psycopg / SQLAlchemy when ready)."""

from __future__ import annotations

from typing import Any

from apps.data_pipeline.common.config import get_settings


def get_postgres_connection() -> Any:
    """
    Return a DB connection or pool.

    Raises:
        RuntimeError: if DATABASE_URL is not configured.
    """
    url = get_settings().database_url
    if not url:
        raise RuntimeError("DATABASE_URL is not set; cannot open Postgres connection.")
    # TODO: return psycopg.Connection.connect(url) or engine
    return None
