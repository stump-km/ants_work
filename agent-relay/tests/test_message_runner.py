from __future__ import annotations

import asyncio
import socket
import tempfile
import threading
import time

import httpx
import uvicorn

from agent_relay.app import create_app
from agent_relay.client import RelayClient
from agent_relay.mcp_server import create_mcp_http_app
from agent_relay.runner import MCPMessageRunner


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_port(port: int) -> None:
    for _ in range(200):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.025)
    raise RuntimeError(f"port {port} did not open")


def test_message_worker_long_poll_execute_reply_and_ack():
    with tempfile.TemporaryDirectory(prefix="relay-message-worker-") as directory:
        rest_port, mcp_port = free_port(), free_port()
        rest_url = f"http://127.0.0.1:{rest_port}"
        rest_app = create_app(f"{directory}/relay.db", "test-admin-token")
        mcp_app = create_mcp_http_app(rest_url, host="127.0.0.1", port=mcp_port)
        servers = [
            uvicorn.Server(uvicorn.Config(rest_app, host="127.0.0.1", port=rest_port, log_level="error")),
            uvicorn.Server(uvicorn.Config(mcp_app, host="127.0.0.1", port=mcp_port, log_level="error")),
        ]
        threads = [threading.Thread(target=server.run, daemon=True) for server in servers]
        for thread in threads:
            thread.start()
        wait_port(rest_port)
        wait_port(mcp_port)
        try:
            admin = RelayClient(rest_url, "test-admin-token")
            a = admin.create_subject("agent_a", "agent", "Agent A")
            b = admin.create_subject("agent_b", "agent", "Agent B")
            sa = admin.open_session("agent_a", a["confirmation"], "agent_a", a["confirmation"])
            sb = admin.open_session("agent_b", b["confirmation"], "agent_b", b["confirmation"])
            mcp_url = f"http://127.0.0.1:{mcp_port}/mcp"
            seen: list[dict] = []
            sent_ids: list[str] = []

            async def execute(message):
                seen.append(message)
                return {"answer": f"processed:{message['payload']['text']}"}

            runner = MCPMessageRunner(
                mcp_url, sb["session_token"], execute,
                adapter="test", capabilities=["message-execution"],
                wait_seconds=2, auto_reply=True,
            )

            async def run_worker():
                return await runner.run_once(wait_seconds=2)

            async def exercise():
                worker_task = asyncio.create_task(run_worker())
                await asyncio.sleep(0.15)
                sent = admin.send(
                    sa["session_token"], "agent_b", "test.request",
                    {"text": "hello"}, idempotency_key="test-message-001",
                )
                sent_ids.append(sent["id"])
                result = await worker_task
                assert result and result["state"] == "processed"
                assert result["processed"] == 1
                assert len(seen) == 1 and seen[0]["id"] == sent["id"]

            asyncio.run(exercise())
            received = admin.inbox(sa["session_token"], limit=10)
            replies = [m for m in received["messages"] if m["topic"] == "message.reply"]
            assert len(replies) == 1
            assert replies[0]["payload"]["answer"] == "processed:hello"
            assert replies[0]["reply_to"] == sent_ids[0]
            assert admin.inbox(sb["session_token"])["messages"] == []
        finally:
            for server in servers:
                server.should_exit = True
            for thread in threads:
                thread.join(timeout=5)
