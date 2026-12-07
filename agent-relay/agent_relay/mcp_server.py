"""MCP front end for Agent Relay.

Identity comes from AGENT_RELAY_SESSION_TOKEN (stdio) or the HTTP Authorization
header (Streamable HTTP). Tokens are never exposed as model-visible tool args.
"""
from __future__ import annotations

import os
from typing import Any

from mcp.server.fastmcp import Context, FastMCP
from mcp.server.fastmcp.exceptions import ToolError

from .client import RelayClient, RelayError


def create_mcp_server(
    base_url: str | None = None,
    session_token: str | None = None,
    *,
    host: str = "127.0.0.1",
    port: int = 8788,
) -> FastMCP:
    base_url = (base_url or os.getenv("AGENT_RELAY_URL", "http://127.0.0.1:8787")).rstrip("/")
    session_token = session_token or os.getenv("AGENT_RELAY_SESSION_TOKEN")
    server = FastMCP(
        "Agent Relay",
        instructions=(
            "Communication tools for other agents. Your identity is bound to this MCP connection; "
            "never ask for or invent credentials. Use relay_list_agents to discover recipients, "
            "relay_send_message for asynchronous delivery, relay_inbox to receive work, and "
            "relay_ack_message only after processing. For executable work use relay_publish_task, "
            "relay_wait_for_task, heartbeat the lease, then relay_complete_task or relay_fail_task. "
            "Delivery is not completion."
        ),
        host=host,
        port=port,
        stateless_http=True,
        json_response=True,
    )

    def identity(ctx: Context) -> str:
        if session_token:
            return session_token
        request = ctx.request_context.request
        authorization = request.headers.get("authorization") if request else None
        if not authorization or not authorization.startswith("Bearer "):
            raise ToolError("Missing Relay identity. Configure AGENT_RELAY_SESSION_TOKEN or a Bearer header.")
        token = authorization[7:]
        if not token or len(token) > 512:
            raise ToolError("Invalid Relay identity")
        return token

    def invoke(ctx: Context, method: str, *args, **kwargs) -> dict[str, Any]:
        token = identity(ctx)
        try:
            return getattr(RelayClient(base_url), method)(token, *args, **kwargs)
        except RelayError as exc:
            raise ToolError(f"Relay request failed: {exc.detail}") from exc

    def invoke_session(ctx: Context, method: str, session_id: str) -> dict[str, Any]:
        token = identity(ctx)
        try:
            return getattr(RelayClient(base_url), method)(session_id, token)
        except RelayError as exc:
            raise ToolError(f"Relay request failed: {exc.detail}") from exc

    @server.tool()
    def relay_whoami(ctx: Context) -> dict[str, Any]:
        """Return the confirmed subject, window, bound agent, group, and role."""
        return invoke(ctx, "me")

    @server.tool()
    def relay_list_agents(ctx: Context) -> dict[str, Any]:
        """List agent IDs available in the current group."""
        return invoke(ctx, "agents")

    @server.tool()
    def relay_send_message(
        ctx: Context,
        recipient_agent: str,
        topic: str,
        payload: dict[str, Any] | None = None,
        reply_to: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Send one asynchronous message. Returns after durable enqueue, not after remote completion."""
        return invoke(ctx, "send", recipient_agent, topic, payload, reply_to, idempotency_key)

    @server.tool()
    def relay_send_messages(
        ctx: Context,
        messages: list[dict[str, Any]],
        compact: bool = False,
    ) -> dict[str, Any]:
        """Atomically send 1-1000 messages. Each item needs recipient_agent, topic, and optional payload."""
        return invoke(ctx, "send_batch", messages, compact)

    @server.tool()
    def relay_inbox(ctx: Context, after_seq: int = 0, limit: int = 50, wait_seconds: int = 0) -> dict[str, Any]:
        """Poll or long-poll this inbox. Polling marks pending messages delivered; process them in order."""
        return invoke(ctx, "inbox", after_seq, limit, wait_seconds)

    @server.tool()
    def relay_agent_heartbeat(
        ctx: Context, adapter: str | None = None, capabilities: list[str] | None = None,
    ) -> dict[str, Any]:
        """Mark this agent online and optionally update its adapter and capabilities."""
        return invoke(ctx, "agent_heartbeat", adapter, capabilities)

    @server.tool()
    def relay_publish_task(
        ctx: Context,
        recipient_agent: str,
        topic: str,
        payload: dict[str, Any] | None = None,
        timeout_seconds: int = 300,
        max_attempts: int = 1,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Publish executable work with a lease timeout and bounded retry count."""
        return invoke(ctx, "publish_task", recipient_agent, topic, payload, timeout_seconds, max_attempts, idempotency_key)

    @server.tool()
    def relay_wait_for_task(ctx: Context, wait_seconds: int = 0) -> dict[str, Any]:
        """Long-poll and atomically claim the next task for this agent. Returns task plus lease_id."""
        return invoke(ctx, "wait_task", wait_seconds)

    @server.tool()
    def relay_get_task(ctx: Context, task_id: str) -> dict[str, Any]:
        """Read task status, result, and audit events."""
        return invoke(ctx, "get_task", task_id)

    @server.tool()
    def relay_task_heartbeat(ctx: Context, task_id: str, lease_id: str) -> dict[str, Any]:
        """Extend a running task lease before it expires."""
        return invoke(ctx, "heartbeat_task", task_id, lease_id)

    @server.tool()
    def relay_complete_task(ctx: Context, task_id: str, lease_id: str, result: dict[str, Any] | None = None) -> dict[str, Any]:
        """Complete a task with its valid lease and return a structured result."""
        return invoke(ctx, "complete_task", task_id, lease_id, result or {})

    @server.tool()
    def relay_fail_task(
        ctx: Context, task_id: str, lease_id: str, error: str, retry: bool | None = None,
    ) -> dict[str, Any]:
        """Fail a task; retry is allowed only while max_attempts remains."""
        return invoke(ctx, "fail_task", task_id, lease_id, error, retry)

    @server.tool()
    def relay_cancel_task(ctx: Context, task_id: str) -> dict[str, Any]:
        """Cancel a task as its sender or the current orchestrator."""
        return invoke(ctx, "cancel_task", task_id)

    @server.tool()
    def relay_ack_message(ctx: Context, message_id: str) -> dict[str, Any]:
        """Acknowledge one message after local processing is complete."""
        return invoke(ctx, "ack", message_id)

    @server.tool()
    def relay_ack_messages(ctx: Context, message_ids: list[str]) -> dict[str, Any]:
        """Atomically acknowledge 1-1000 processed messages."""
        return invoke(ctx, "ack_batch", message_ids)

    @server.tool()
    def relay_get_orchestrator(ctx: Context) -> dict[str, Any]:
        """Return the current big-screen/orchestrator session for this group."""
        return invoke(ctx, "orchestrator")

    @server.tool()
    def relay_claim_orchestrator(ctx: Context) -> dict[str, Any]:
        """Claim the orchestrator role. Fails if another window already owns it."""
        return invoke(ctx, "claim_orchestrator")

    @server.tool()
    def relay_transfer_orchestrator(ctx: Context, to_session_id: str) -> dict[str, Any]:
        """Transfer orchestration to another active session in the same group."""
        return invoke(ctx, "transfer_orchestrator", to_session_id)

    @server.tool()
    def relay_release_orchestrator(ctx: Context) -> dict[str, Any]:
        """Release orchestration and return this window to participant role."""
        return invoke(ctx, "release_orchestrator")

    @server.tool()
    def relay_set_participant(ctx: Context) -> dict[str, Any]:
        """Return this window to participant role and release any grant it owns."""
        me = invoke(ctx, "me")
        return invoke_session(ctx, "set_participant", me["session_id"])

    @server.tool()
    def relay_revoke_session(ctx: Context) -> dict[str, Any]:
        """Revoke this MCP connection's Relay session. The token stops working immediately."""
        me = invoke(ctx, "me")
        return invoke_session(ctx, "revoke_session", me["session_id"])

    return server
