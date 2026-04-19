"""Environment-backed settings (extend as you add secrets and URLs)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache


@dataclass(frozen=True)
class Settings:
    """Minimal settings surface; add fields as the pipeline grows."""

    database_url: str = ""
    duckdb_path: str = ""
    raw_storage_path: str = "./data/raw"
    gmail_label: str = "INBOX"


@lru_cache
def get_settings() -> Settings:
    return Settings(
        database_url=os.environ.get("DATABASE_URL", ""),
        duckdb_path=os.environ.get("DUCKDB_PATH", "./data/analytics.duckdb"),
        raw_storage_path=os.environ.get("RAW_STORAGE_PATH", "./data/raw"),
        gmail_label=os.environ.get("GMAIL_PIPELINE_LABEL", "INBOX"),
    )
