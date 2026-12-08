from __future__ import annotations

import json
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


class RelayError(RuntimeError):
    def __init__(self, status: int, detail: str):
        super().__init__(f"HTTP {status}: {detail}")
        self.status = status
        self.detail = detail


class RelayClient:
    """Small synchronous client for humans and agent processes."""

    def __init__(self, base_url: str = "http://127.0.0.1:8787", admin_token: str | None = None):
        self.base_url = base_url.rstrip("/")
        self.admin_token = admin_token

    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        token: str | None = None,
    ) -> dict[str, Any]:
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if self.admin_token:
            headers["X-Admin-Token"] = self.admin_token
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        request = Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            with urlopen(request, timeout=15) as response:
                raw = response.read()
                return json.loads(raw) if raw else {}
        except HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                detail = json.loads(raw).get("detail", raw)
            except json.JSONDecodeError:
                detail = raw
            raise RelayError(exc.code, str(detail)) from exc
        except URLError as exc:
            raise RelayError(0, str(exc.reason)) from exc

    def create_subject(
        self, subject_id: str, kind: str, display_name: str, group_id: str = "default"
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/subjects",
            {
                "subject_id": subject_id,
                "kind": kind,
                "display_name": display_name,
                "group_id": group_id,
            },
        )

    def open_session(
        self, subject_id: str, confirmation: str, agent_id: str | None = None,
        agent_confirmation: str | None = None, group_id: str = "default",
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/sessions/open",
            {
                "subject_id": subject_id,
                "confirmation": confirmation,
                "agent_id": agent_id,
                "agent_confirmation": agent_confirmation,
                "group_id": group_id,
            },
        )

    def session(self, session_id: str, token: str) -> dict[str, Any]:
        return self._request("GET", f"/sessions/{session_id}", token=token)

    def me(self, token: str) -> dict[str, Any]:
        return self._request("GET", "/sessions/me", token=token)

    def change_subject(
        self, session_id: str, token: str, subject_id: str, confirmation: str,
        agent_confirmation: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/sessions/{session_id}/subject",
            {"subject_id": subject_id, "confirmation": confirmation, "agent_confirmation": agent_confirmation},
            token,
        )

    def revoke_session(self, session_id: str, token: str) -> dict[str, Any]:
        return self._request("POST", f"/sessions/{session_id}/revoke", token=token)

    def agents(self, token: str) -> dict[str, Any]:
        return self._request("GET", "/agents", token=token)

    def agent_heartbeat(
        self, token: str, adapter: str | None = None, capabilities: list[str] | None = None,
        wake_url: str | None = None, wake_token: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST", "/agents/heartbeat",
            {"adapter": adapter, "capabilities": capabilities, "wake_url": wake_url, "wake_token": wake_token},
            token,
        )

    def send(
        self,
        token: str,
        recipient_agent: str,
        topic: str,
        payload: dict[str, Any] | None = None,
        reply_to: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/messages/send",
            {
                "recipient_agent": recipient_agent,
                "topic": topic,
                "payload": payload or {},
                "reply_to": reply_to,
                "idempotency_key": idempotency_key,
            },
            token,
        )

    def send_batch(self, token: str, messages: list[dict[str, Any]], compact: bool = False) -> dict[str, Any]:
        return self._request("POST", "/messages/send_batch", {"messages": messages, "compact": compact}, token)

    def inbox(self, token: str, after_seq: int = 0, limit: int = 50, wait_seconds: int = 0) -> dict[str, Any]:
        return self._request(
            "GET", f"/messages/inbox?after_seq={after_seq}&limit={limit}&wait_seconds={wait_seconds}", token=token
        )

    def ack(self, token: str, message_id: str) -> dict[str, Any]:
        return self._request("POST", "/messages/ack", {"message_id": message_id}, token)

    def ack_batch(self, token: str, message_ids: list[str]) -> dict[str, Any]:
        return self._request("POST", "/messages/ack_batch", {"message_ids": message_ids}, token)

