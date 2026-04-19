"""Canonical merchant names (dedupe / title case / alias table)."""

from __future__ import annotations


def normalize_merchant(name: str) -> str:
    cleaned = " ".join(name.split()).strip()
    return cleaned[:200] if cleaned else "unknown"
