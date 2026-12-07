"""MCP runners for leased tasks and ordinary asynchronous messages."""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

logger = logging.getLogger(__name__)

ExecuteFn = Callable[[dict[str, Any]], dict[str, Any] | Awaitable[dict[str, Any]]]
MessageExecuteFn = Callable[
    [dict[str, Any]],
    dict[str, Any] | None | Awaitable[dict[str, Any] | None],
]


def _tool_data(result) -> dict[str, Any]:
    if result.isError:
        raise RuntimeError(f"MCP tool failed: {result.content}")
    if result.structuredContent is not None:
        return result.structuredContent
    return json.loads(result.content[0].text)


class _MCPWorker:
    def __init__(
        self,
        mcp_url: str,
        session_token: str,
        *,
        adapter: str,
        capabilities: list[str] | None,
        reconnect_seconds: float,
    ):
        self.mcp_url = mcp_url
        self.session_token = session_token
        self.adapter = adapter
        self.capabilities = capabilities or []
        self.reconnect_seconds = reconnect_seconds
        self._stopping = asyncio.Event()

    def stop(self) -> None:
        self._stopping.set()


class MCPAgentRunner(_MCPWorker):
    """Consume leased tasks and execute them with a caller-supplied adapter."""

    def __init__(
        self,
        mcp_url: str,
        session_token: str,
        execute: ExecuteFn,
        *,
        adapter: str = "generic",
        capabilities: list[str] | None = None,
        reconnect_seconds: float = 2.0,
    ):
        super().__init__(
            mcp_url, session_token, adapter=adapter,
            capabilities=capabilities, reconnect_seconds=reconnect_seconds,
        )
        self.execute = execute

    async def _call(self, session: ClientSession, name: str, arguments: dict[str, Any] | None = None):
        return _tool_data(await session.call_tool(name, arguments or {}))

    async def _heartbeat_loop(self, session: ClientSession, task_id: str, lease_id: str, timeout_seconds: int):
        interval = max(1, timeout_seconds / 3)
        while True:
            await asyncio.sleep(interval)
            await self._call(session, "relay_task_heartbeat", {"task_id": task_id, "lease_id": lease_id})

    async def run_once(self, wait_seconds: int = 30) -> dict[str, Any] | None:
        async with (
            httpx.AsyncClient(
                headers={"Authorization": f"Bearer {self.session_token}"},
                timeout=60,
                trust_env=False,
            ) as http_client,
            streamable_http_client(self.mcp_url, http_client=http_client) as (read, write, _),
            ClientSession(read, write) as session,
        ):
            await session.initialize()
            await self._call(session, "relay_agent_heartbeat", {
                "adapter": self.adapter, "capabilities": self.capabilities,
            })
            claimed = await self._call(session, "relay_wait_for_task", {"wait_seconds": wait_seconds})
            task = claimed.get("task")
            if not task:
                return None
            heartbeat = asyncio.create_task(self._heartbeat_loop(
                session, task["id"], task["lease_id"], task["timeout_seconds"],
            ))
            try:
                value = self.execute(task)
                if inspect.isawaitable(value):
                    value = await value
                await self._call(session, "relay_complete_task", {
                    "task_id": task["id"], "lease_id": task["lease_id"], "result": value,
                })
                return {"task_id": task["id"], "state": "succeeded", "result": value}
            except Exception as exc:
                logger.exception("Task %s failed", task["id"])
                await self._call(session, "relay_fail_task", {
                    "task_id": task["id"], "lease_id": task["lease_id"], "error": str(exc)[:2000],
                })
                return {"task_id": task["id"], "state": "failed", "error": str(exc)}
            finally:
                heartbeat.cancel()
                try:
                    await heartbeat
                except asyncio.CancelledError:
                    pass

    async def run_forever(self, wait_seconds: int = 30) -> None:
        while not self._stopping.is_set():
            try:
                result = await self.run_once(wait_seconds)
                if result:
                    logger.info("Task finished: %s", result)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Task runner connection failed; reconnecting")
                try:
                    await asyncio.wait_for(self._stopping.wait(), timeout=self.reconnect_seconds)
                except TimeoutError:
                    pass


class MCPMessageRunner(_MCPWorker):
    """Long-poll messages, execute a handler, optionally reply, then ACK.

    Delivery is at-least-once. A message is acknowledged only after handler
    completion and reply enqueue. Reply idempotency keys prevent duplicate
    replies if the worker crashes between sending a reply and acknowledging
    the source message.
    """

    def __init__(
        self,
        mcp_url: str,
        session_token: str,
        execute: MessageExecuteFn,
        *,
        adapter: str = "generic",
        capabilities: list[str] | None = None,
        batch_size: int = 10,
        wait_seconds: int = 30,
        reconnect_seconds: float = 2.0,
        reply_topic: str = "message.reply",
        auto_reply: bool = True,
    ):
        super().__init__(
            mcp_url, session_token, adapter=adapter,
            capabilities=capabilities, reconnect_seconds=reconnect_seconds,
        )
        if not 1 <= batch_size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")
        if not 0 <= wait_seconds <= 30:
            raise ValueError("wait_seconds must be between 0 and 30")
        self.execute = execute
        self.batch_size = batch_size
        self.wait_seconds = wait_seconds
        self.reply_topic = reply_topic
        self.auto_reply = auto_reply
        self.after_seq = 0

    async def _call(self, session: ClientSession, name: str, arguments: dict[str, Any] | None = None):
        return _tool_data(await session.call_tool(name, arguments or {}))

    async def run_once(self, wait_seconds: int | None = None) -> dict[str, Any] | None:
        wait = self.wait_seconds if wait_seconds is None else wait_seconds
        if not 0 <= wait <= 30:
            raise ValueError("wait_seconds must be between 0 and 30")
        async with (
            httpx.AsyncClient(
                headers={"Authorization": f"Bearer {self.session_token}"},
                timeout=wait + 30,
                trust_env=False,
            ) as http_client,
            streamable_http_client(self.mcp_url, http_client=http_client) as (read, write, _),
            ClientSession(read, write) as session,
        ):
            await session.initialize()
            await self._call(session, "relay_agent_heartbeat", {
                "adapter": self.adapter, "capabilities": self.capabilities,
            })
            inbox = await self._call(session, "relay_inbox", {
                "after_seq": self.after_seq,
                "limit": self.batch_size,
                "wait_seconds": wait,
            })
            messages = inbox.get("messages", [])
            if not messages:
                return None

            processed = 0
            for message in messages:
                message_id = message["id"]
                try:
                    reply = self.execute(message)
                    if inspect.isawaitable(reply):
                        reply = await reply
                    if reply is not None and not isinstance(reply, dict):
                        raise TypeError("message handler must return a dict or None")

                    sender = message.get("sender_agent")
                    if self.auto_reply and sender and reply is not None:
                        await self._call(session, "relay_send_message", {
                            "recipient_agent": sender,
                            "topic": self.reply_topic,
                            "payload": reply,
                            "reply_to": message_id,
                            "idempotency_key": f"worker-reply-{message_id}",
                        })

                    await self._call(session, "relay_ack_message", {"message_id": message_id})
                    self.after_seq = max(self.after_seq, int(message["seq"]))
                    processed += 1
                except Exception as exc:
                    logger.exception("Message %s was not acknowledged; it will be retried", message_id)
                    return {
                        "state": "retrying", "message_id": message_id,
                        "processed": processed, "error": str(exc),
                        "after_seq": self.after_seq,
                    }
            return {"state": "processed", "processed": processed, "after_seq": self.after_seq}

    async def run_forever(self) -> None:
        while not self._stopping.is_set():
            try:
                result = await self.run_once()
                if result:
                    logger.info("Message worker result: %s", result)
                if result and result.get("state") == "retrying":
                    try:
                        await asyncio.wait_for(self._stopping.wait(), timeout=self.reconnect_seconds)
                    except TimeoutError:
                        pass
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Message worker connection failed; reconnecting")
                try:
                    await asyncio.wait_for(self._stopping.wait(), timeout=self.reconnect_seconds)
                except TimeoutError:
                    pass
