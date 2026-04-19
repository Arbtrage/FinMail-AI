"""Orchestrates incremental fetch using checkpoint + storage."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from apps.data_pipeline.ingestion.clients.gmail_client import GmailClient
from apps.data_pipeline.ingestion.state.checkpoint import load_checkpoint, save_checkpoint
from apps.data_pipeline.ingestion.storage.raw_writer import write_raw_messages


def fetch_new_emails(logical_date: Any = None) -> dict[str, Any]:
    """
    Load checkpoint, list new Gmail message ids, persist raw JSON, advance checkpoint.

    Returns:
        Summary dict for logging / XCom.
    """
    client = GmailClient()
    checkpoint = load_checkpoint()
    ids = client.list_message_ids(label_ids=["INBOX"])
    messages = [client.get_message_raw(m["id"]) for m in ids.get("messages", []) if "id" in m]
    written = write_raw_messages(messages, partition_hint=logical_date)
    checkpoint["last_run_at"] = datetime.now(timezone.utc).isoformat()
    save_checkpoint(checkpoint)
    return {
        "emails_fetched": len(messages),
        "files_written": written,
        "status": "ok" if written >= 0 else "error",
    }
