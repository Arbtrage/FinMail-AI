"""Track last successful fetch (timestamp or history id)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from apps.data_pipeline.common.config import get_settings


def _checkpoint_path() -> Path:
    base = Path(get_settings().raw_storage_path)
    base.mkdir(parents=True, exist_ok=True)
    return base / ".ingestion_checkpoint.json"


def load_checkpoint() -> dict[str, Any]:
    path = _checkpoint_path()
    if not path.exists():
        return {"last_history_id": None, "last_synced_at": None}
    return json.loads(path.read_text(encoding="utf-8"))


def save_checkpoint(data: dict[str, Any]) -> None:
    path = _checkpoint_path()
    path.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
