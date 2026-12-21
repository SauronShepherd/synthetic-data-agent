"""Small, dependency-free client for the Databricks Genie conversation API.

The client deliberately treats natural-language instructions as presentation only;
authorization remains in the persisted semantic registry and Spark executor.
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


class GenieClientError(RuntimeError):
    """Raised for transport, API, timeout, or malformed Genie responses."""


@dataclass(frozen=True, slots=True)
class GenieEvidence:
    space_id: str
    conversation_id: str
    message_id: str
    status: str
    sql: str | None
    result: Any
    references: tuple[dict[str, Any], ...]
    visualizations: tuple[dict[str, Any], ...]


class GenieClient:
    def __init__(
        self,
        *,
        host: str | None = None,
        token: str | None = None,
        space_id: str,
        timeout_seconds: float = 120.0,
        poll_interval_seconds: float = 1.0,
        transport: Callable[[str, str, dict[str, Any] | None], dict[str, Any]] | None = None,
    ) -> None:
        self.host = (host or os.environ.get("DATABRICKS_HOST", "")).rstrip("/")
        self.token = token or os.environ.get("DATABRICKS_TOKEN", "")
        self.space_id = space_id
        self.timeout_seconds = timeout_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self._transport = transport or self._request
        if not self.space_id.strip():
            raise ValueError("space_id is required")
        if transport is None and (not self.host or not self.token):
            raise ValueError("DATABRICKS_HOST and DATABRICKS_TOKEN are required")

    def _request(self, method: str, path: str, body: dict[str, Any] | None) -> dict[str, Any]:
        request = urllib.request.Request(
            f"{self.host}{path}",
            data=None if body is None else json.dumps(body).encode(),
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
            method=method,
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                payload = response.read().decode()
        except (urllib.error.URLError, TimeoutError) as exc:
            raise GenieClientError(f"Genie API request failed: {exc}") from exc
        try:
            result = json.loads(payload) if payload else {}
        except json.JSONDecodeError as exc:
            raise GenieClientError("Genie API returned invalid JSON") from exc
        if not isinstance(result, dict):
            raise GenieClientError("Genie API returned an unexpected payload")
        return result

    def start_conversation(self, question: str) -> dict[str, Any]:
        if not question.strip():
            raise ValueError("question is required")
        return self._transport(
            "POST", f"/api/2.0/genie/spaces/{self.space_id}/start-conversation", {"content": question}
        )

    def send_message(self, conversation_id: str, question: str) -> dict[str, Any]:
        if not conversation_id.strip() or not question.strip():
            raise ValueError("conversation_id and question are required")
        return self._transport(
            "POST",
            f"/api/2.0/genie/spaces/{self.space_id}/conversations/{conversation_id}/messages",
            {"content": question},
        )

    def get_message(self, conversation_id: str, message_id: str) -> dict[str, Any]:
        return self._transport(
            "GET",
            f"/api/2.0/genie/spaces/{self.space_id}/conversations/{conversation_id}/messages/{message_id}",
            None,
        )

    def wait_for_message(self, conversation_id: str, message_id: str) -> dict[str, Any]:
        deadline = time.monotonic() + self.timeout_seconds
        while True:
            message = self.get_message(conversation_id, message_id)
            status = str(message.get("status", "")).upper()
            if status in {"COMPLETED", "FAILED", "CANCELLED", "ERROR"}:
                return message
            if time.monotonic() >= deadline:
                raise GenieClientError(f"Genie message timed out: {message_id}")
            time.sleep(self.poll_interval_seconds)

    def run(self, question: str, *, conversation_id: str | None = None) -> GenieEvidence:
        started = self.start_conversation(question) if conversation_id is None else self.send_message(conversation_id, question)
        conversation = conversation_id or started.get("conversation_id")
        message_id = started.get("message_id") or started.get("id")
        if not conversation or not message_id:
            raise GenieClientError("Genie response omitted conversation_id or message_id")
        message = self.wait_for_message(str(conversation), str(message_id))
        attachments = tuple(item for item in message.get("attachments", ()) if isinstance(item, dict))
        sql = next((item.get("query") or item.get("sql") for item in attachments if item.get("query") or item.get("sql")), None)
        result = next((item.get("query_result") or item.get("result") for item in attachments if item.get("query_result") or item.get("result")), None)
        refs = tuple(item for item in message.get("references", ()) if isinstance(item, dict))
        visuals = tuple(item for item in attachments if item.get("visualization") is not None)
        return GenieEvidence(str(self.space_id), str(conversation), str(message_id), str(message.get("status", "")), sql, result, refs, visuals)
