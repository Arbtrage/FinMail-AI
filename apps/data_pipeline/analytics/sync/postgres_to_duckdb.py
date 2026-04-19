"""Copy new/updated fact rows from Postgres into DuckDB."""

from __future__ import annotations

from typing import Any


def sync_incremental(watermark: str | None = None) -> dict[str, Any]:
    """
    TODO: SELECT from Postgres where txn_id > :watermark; INSERT into DuckDB fact table.

    Returns:
        Summary for XCom / logging.
    """
    _ = watermark
    # TODO: con = get_duckdb_connection(); attach postgres or COPY via arrow
    return {"rows_synced": 0, "watermark_applied": watermark}
