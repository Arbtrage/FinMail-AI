"""Write immutable raw payloads (JSON) partitioned by date."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from apps.data_pipeline.common.config import get_settings


def write_raw_messages(messages: list[dict[str, Any]], partition_hint: Any = None) -> int:
    """
    Persist each message as a JSON file under ``raw_storage_path/YYYY/MM/DD``.

    Returns:
        Number of files written.
    """
    if not messages:
        return 0

    base = Path(get_settings().raw_storage_path)
    when = partition_hint or datetime.now(timezone.utc)
    if hasattr(when, "strftime"):
        day_dir = Path(when.strftime("%Y/%m/%d"))
    else:
        day_dir = Path(datetime.now(timezone.utc).strftime("%Y/%m/%d"))
    out_dir = base / day_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    count = 0
    for msg in messages:
        mid = str(msg.get("id", f"unknown-{count}"))
        target = out_dir / f"{mid}.json"
        target.write_text(json.dumps(msg, default=str), encoding="utf-8")
        count += 1
    return count
