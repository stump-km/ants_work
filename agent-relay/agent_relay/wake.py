from __future__ import annotations

import asyncio
import time
from typing import Any

import httpx

from .db import Store


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


async def wake_dispatch_loop(store: Store, stop: asyncio.Event) -> None:
    """Deliver durable message-created events to registered HTTPS wake endpoints.

    Delivery is at-least-once: a receiver must deduplicate by message_id.
    This loop only triggers the recipient's own runtime; it never executes an Agent.
    """
    while not stop.is_set():
        now = _now_ms()
        with store.write() as conn:
            row = conn.execute(
                """
                SELECT w.*, p.wake_url, p.wake_token
                FROM wake_outbox w
                LEFT JOIN agent_profiles p ON p.agent_id = w.agent_id
                WHERE (w.status = 'pending' AND w.next_attempt_at <= ?)
                   OR (w.status = 'sending' AND COALESCE(w.lease_until, 0) <= ?)
                ORDER BY w.id LIMIT 1
                """,
                (now, now),
            ).fetchone()
            if row is None:
                event = None
            else:
                event = dict(row)
                conn.execute(
                    "UPDATE wake_outbox SET status='sending', lease_until=?, attempts=attempts+1, updated_at=? WHERE id=?",
                    (now + 30_000, now, row["id"]),
                )
        if event is None:
            try:
                await asyncio.wait_for(stop.wait(), timeout=0.5)
            except asyncio.TimeoutError:
                pass
            continue

        if not event.get("wake_url"):
            with store.write() as conn:
                conn.execute(
                    "UPDATE wake_outbox SET status='unsupported', lease_until=NULL, last_error='No wake endpoint registered', updated_at=? WHERE id=?",
                    (_now_ms(), event["id"]),
                )
            continue

        headers = {"Content-Type": "application/json", "X-Agent-Relay-Event": "message.created"}
        if event.get("wake_token"):
            headers["Authorization"] = "Bearer " + event["wake_token"]
        payload: dict[str, Any] = {
            "event": "message.created",
            "message_id": event["message_id"],
            "recipient_agent": event["agent_id"],
            "group_id": event["group_id"],
        }
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(5.0), follow_redirects=False) as client:
                response = await client.post(event["wake_url"], json=payload, headers=headers)
            if 200 <= response.status_code < 300:
                with store.write() as conn:
                    conn.execute(
                        "UPDATE wake_outbox SET status='sent', lease_until=NULL, last_error=NULL, updated_at=? WHERE id=?",
                        (_now_ms(), event["id"]),
                    )
                continue
            error = f"HTTP {response.status_code}"
        except Exception as exc:
            error = type(exc).__name__

        now = _now_ms()
        attempts = int(event["attempts"]) + 1
        if attempts >= 8:
            next_status, next_at = "failed", now
        else:
            next_status = "pending"
            next_at = now + min(300_000, 1_000 * (2 ** min(attempts - 1, 8)))
        with store.write() as conn:
            conn.execute(
                "UPDATE wake_outbox SET status=?, lease_until=NULL, next_attempt_at=?, last_error=?, updated_at=? WHERE id=?",
                (next_status, next_at, error[:200], now, event["id"]),
            )
