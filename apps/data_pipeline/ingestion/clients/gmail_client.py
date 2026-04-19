"""Thin Gmail API wrapper (implement with google-api-python-client)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class GmailClient:
    """Placeholder client; replace with authenticated Google API service."""

    user_id: str = "me"

    def list_message_ids(self, label_ids: list[str], page_token: str | None = None) -> dict[str, Any]:
        # TODO: gmail.users().messages().list(userId=..., labelIds=...)
        return {"messages": [], "nextPageToken": None}

    def get_message_raw(self, message_id: str) -> dict[str, Any]:
        # TODO: gmail.users().messages().get(userId=..., id=..., format="full")
        return {"id": message_id, "raw": ""}
