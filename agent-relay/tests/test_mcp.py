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
from agent_relay.runner import MCPAgentRunner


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


def test_mcp_end_to_end_over_streamable_http():
    with tempfile.TemporaryDirectory(prefix="relay-mcp-test-") as directory:
        rest_port, mcp_port = free_port(), free_port()
        rest_url = f"http://127.0.0.1:{rest_port}"
        rest_app = create_app(f"{directory}/relay.db", "test-admin-token")
        mcp_app = create_mcp_http_app(rest_url, host="127.0.0.1", port=mcp_port)
        rest_server = uvicorn.Server(uvicorn.Config(rest_app, host="127.0.0.1", port=rest_port, log_level="error"))
        mcp_server = uvicorn.Server(uvicorn.Config(mcp_app, host="127.0.0.1", port=mcp_port, log_level="error"))
        threads = [threading.Thread(target=server.run, daemon=True) for server in (rest_server, mcp_server)]
        for thread in threads:
            thread.start()
        wait_port(rest_port)
        wait_port(mcp_port)
        try:
            with httpx.Client(base_url=rest_url, headers={"X-Admin-Token": "test-admin-token"}, trust_env=False) as client:
                a = client.post("/subjects", json={"subject_id": "agent_a", "kind": "agent", "display_name": "A"}).json()
                b = client.post("/subjects", json={"subject_id": "agent_b", "kind": "agent", "display_name": "B"}).json()
                sa = client.post("/sessions/open", json={
                    "subject_id": "agent_a", "confirmation": a["confirmation"], "agent_id": "agent_a",
                }).json()
                sb = client.post("/sessions/open", json={
                    "subject_id": "agent_b", "confirmation": b["confirmation"], "agent_id": "agent_b",
                }).json()
            token_a, token_b = sa["session_token"], sb["session_token"]
            mcp_url = f"http://127.0.0.1:{mcp_port}/mcp"

            async def exercise():
                async with (
                    streamable_http_client(mcp_url, http_client=httpx.AsyncClient(headers={"Authorization": f"Bearer {token_a}"}, trust_env=False)) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                        await session.initialize()
                        tools = await session.list_tools()
                        assert "relay_send_message" in {tool.name for tool in tools.tools}
                        assert tool_data(await session.call_tool("relay_whoami"))["agent_id"] == "agent_a"
                        agents = tool_data(await session.call_tool("relay_list_agents"))
                        assert {item["agent_id"] for item in agents["agents"]} == {"agent_a", "agent_b"}
                        sent = tool_data(await session.call_tool("relay_send_message", {
                            "recipient_agent": "agent_b", "topic": "research.request", "payload": {"q": "hello"},
                        }))
                        assert sent["recipient_agent"] == "agent_b"
                        tool_data(await session.call_tool("relay_claim_orchestrator"))
                        tool_data(await session.call_tool("relay_transfer_orchestrator", {"to_session_id": sb["session_id"]}))

                async with (
                    streamable_http_client(mcp_url, http_client=httpx.AsyncClient(headers={"Authorization": f"Bearer {token_b}"}, trust_env=False)) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                        await session.initialize()
                        inbox = tool_data(await session.call_tool("relay_inbox"))
                        assert inbox["messages"][0]["payload"] == {"q": "hello"}
                        tool_data(await session.call_tool("relay_ack_message", {"message_id": inbox["messages"][0]["id"]}))
                        assert tool_data(await session.call_tool("relay_inbox"))["messages"] == []
                        who = tool_data(await session.call_tool("relay_whoami"))
                        assert tool_data(await session.call_tool("relay_get_orchestrator"))["orchestrator"]["session_id"] == who["session_id"]

                async with (
                    streamable_http_client(mcp_url, http_client=httpx.AsyncClient(headers={"Authorization": f"Bearer {token_a}"}, trust_env=False)) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                    await session.initialize()
                    published = tool_data(await session.call_tool("relay_publish_task", {
                        "recipient_agent": "agent_b", "topic": "work.request", "payload": {"value": 9},
                    }))

                async def execute(task):
                    return {"answer": task["payload"]["value"] * 2}

                runner = MCPAgentRunner(mcp_url, token_b, execute, adapter="mock", capabilities=["math"])
                assert (await runner.run_once(wait_seconds=2))["state"] == "succeeded"

                async with (
                    streamable_http_client(mcp_url, http_client=httpx.AsyncClient(headers={"Authorization": f"Bearer {token_a}"}, trust_env=False)) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                    await session.initialize()
                    detail = tool_data(await session.call_tool("relay_get_task", {"task_id": published["id"]}))
                    assert detail["state"] == "succeeded" and detail["result"] == {"answer": 18}
                    inbox = tool_data(await session.call_tool("relay_inbox"))
                    assert inbox["messages"][0]["topic"] == "task.completed"

                # Anonymous clients no longer get a tool-level error: the HTTP
                # guard answers 401 with WWW-Authenticate so OAuth clients
                # start their authorization flow.
                with httpx.Client(trust_env=False) as probe:
                    denied = probe.post(
                        mcp_url,
                        json={
                            "jsonrpc": "2.0", "id": 1, "method": "initialize",
                            "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                                       "clientInfo": {"name": "probe", "version": "1"}},
                        },
                        headers={"Content-Type": "application/json",
                                 "Accept": "application/json, text/event-stream"},
                    )
                    assert denied.status_code == 401
                    assert "resource_metadata=" in denied.headers.get("www-authenticate", "")

                parameters = StdioServerParameters(
                    command=sys.executable,
                    args=["-m", "agent_relay", "mcp", "--transport", "stdio", "--base-url", rest_url],
                    env={**os.environ, "AGENT_RELAY_SESSION_TOKEN": token_a},
                )
                async with (
                    stdio_client(parameters) as (read, write),
                    ClientSession(read, write) as session,
                ):
                        await session.initialize()
                        assert tool_data(await session.call_tool("relay_whoami"))["agent_id"] == "agent_a"

            asyncio.run(exercise())
        finally:
            for server in (mcp_server, rest_server):
                server.should_exit = True
            for thread in threads:
                thread.join(timeout=5)
