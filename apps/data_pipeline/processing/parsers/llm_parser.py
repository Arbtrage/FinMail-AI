"""Optional LLM-based parser for unstructured receipts."""

from __future__ import annotations

from typing import Any


def parse_with_llm(body: str, **_kwargs: Any) -> dict[str, Any]:
    """TODO: call your LLM provider with a strict JSON schema output."""
    return {"amount": None, "merchant": None, "txn_date": None, "raw_snippet": body[:500]}
