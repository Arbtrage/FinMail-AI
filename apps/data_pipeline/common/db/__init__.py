from apps.data_pipeline.common.db.duckdb import get_duckdb_connection
from apps.data_pipeline.common.db.postgres import get_postgres_connection

__all__ = ["get_postgres_connection", "get_duckdb_connection"]
