"""Shapes for raw email payloads (before parsing)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class RawEmailRecord:
    """Normalized in-memory view of a stored raw message."""

    email_id: str
    payload: dict[str, Any]
