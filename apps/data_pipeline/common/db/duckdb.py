"""DuckDB connection helper."""

from __future__ import annotations

from typing import Any

from apps.data_pipeline.common.config import get_settings


def get_duckdb_connection(read_only: bool = False) -> Any:
    try:
        import duckdb
    except ImportError as exc:  # pragma: no cover - optional until analytics runs
        raise RuntimeError("Install duckdb: pip install duckdb") from exc

    path = get_settings().duckdb_path
    return duckdb.connect(database=path, read_only=read_only)
