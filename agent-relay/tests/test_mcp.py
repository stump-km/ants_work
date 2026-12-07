from __future__ import annotations

import asyncio
import json
import os
import socket
import sys
import tempfile
import threading
import time

import httpx
import uvicorn
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.client.streamable_http import streamable_http_client

from agent_relay.app import create_app
from agent_relay.mcp_server import create_mcp_http_app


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


def tool_data(result):
    assert not result.isError, result
    if result.structuredContent is not None:
        return result.structuredContent
    return json.loads(result.content[0].text)


def test_mcp_message_send_receive_reply_and_ack():
    with tempfile.TemporaryDirectory(prefix="relay-mcp-test-") as directory:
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
            with httpx.Client(base_url=rest_url, headers={"X-Admin-Token": "test-admin-token"}, trust_env=False) as client:
                a = client.post("/subjects", json={"subject_id": "agent_a", "kind": "agent", "display_name": "A"}).json()
                b = client.post("/subjects", json={"subject_id": "agent_b", "kind": "agent", "display_name": "B"}).json()
                sa = client.post("/sessions/open", json={"subject_id": "agent_a", "confirmation": a["confirmation"], "agent_id": "agent_a"}).json()
                sb = client.post("/sessions/open", json={"subject_id": "agent_b", "confirmation": b["confirmation"], "agent_id": "agent_b"}).json()

            mcp_url = f"http://127.0.0.1:{mcp_port}/mcp"

            async def exercise():
                async with (
                    streamable_http_client(mcp_url, http_client=httpx.AsyncClient(headers={"Authorization": f"Bearer {sa['session_token']}"}, trust_env=False)) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                    await session.initialize()
                    tools = {tool.name for tool in (await session.list_tools()).tools}
                    assert {"relay_send_message", "relay_inbox", "relay_ack_message"} <= tools
                    assert not any("task" in name or "orchestrator" in name for name in tools)
                    sent = tool_data(await session.call_tool("relay_send_message", {
                        "recipient_agent": "agent_b", "topic": "chat.message", "payload": {"text": "hello"},
                        "idempotency_key": "mcp-message-001",
                    }))
                    assert sent["recipient_agent"] == "agent_b"

                async with (
                    streamable_http_client(mcp_url, http_client=httpx.AsyncClient(headers={"Authorization": f"Bearer {sb['session_token']}"}, trust_env=False)) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                    await session.initialize()
                    inbox = tool_data(await session.call_tool("relay_inbox", {"after_seq": 0, "limit": 10, "wait_seconds": 1}))
                    source = inbox["messages"][0]
                    assert source["payload"] == {"text": "hello"}
                    reply = tool_data(await session.call_tool("relay_send_message", {
                        "recipient_agent": "agent_a", "topic": "chat.reply",
                        "payload": {"text": "processed: hello"}, "reply_to": source["id"],
                    }))
                    assert reply["reply_to"] == source["id"]
                    tool_data(await session.call_tool("relay_ack_message", {"message_id": source["id"]}))

                async with (
                    streamable_http_client(mcp_url, http_client=httpx.AsyncClient(headers={"Authorization": f"Bearer {sa['session_token']}"}, trust_env=False)) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                    await session.initialize()
                    inbox = tool_data(await session.call_tool("relay_inbox"))
                    assert len(inbox["messages"]) == 1
                    assert inbox["messages"][0]["reply_to"] == source["id"]
                    assert inbox["messages"][0]["payload"] == {"text": "processed: hello"}

                with httpx.Client(trust_env=False) as probe:
                    denied = probe.post(
                        mcp_url,
                        json={"jsonrpc": "2.0", "id": 1, "method": "initialize",
                              "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                                         "clientInfo": {"name": "probe", "version": "1"}}},
                        headers={"Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
                    )
                    assert denied.status_code == 401
                    assert "resource_metadata=" in denied.headers.get("www-authenticate", "")

                parameters = StdioServerParameters(
                    command=sys.executable,
                    args=["-m", "agent_relay", "mcp", "--transport", "stdio", "--base-url", rest_url],
                    env={**os.environ, "AGENT_RELAY_SESSION_TOKEN": sa["session_token"]},
                )
                async with stdio_client(parameters) as (read, write), ClientSession(read, write) as session:
                    await session.initialize()
                    assert tool_data(await session.call_tool("relay_whoami"))["agent_id"] == "agent_a"

            asyncio.run(exercise())
        finally:
            for server in servers:
                server.should_exit = True
            for thread in threads:
                thread.join(timeout=5)
