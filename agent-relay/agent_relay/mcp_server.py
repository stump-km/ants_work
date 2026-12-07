"""MCP front end for Agent Relay.

Identity comes from AGENT_RELAY_SESSION_TOKEN (stdio), the HTTP Authorization
header (Streamable HTTP), or the `?token=<session_token>` query parameter.
The query parameter exists for URL-only clients (e.g. the Gemini app) that
cannot set a custom header: they connect to /mcp?token=<session_token>.
Tokens are never exposed as model-visible tool args.

For the Streamable HTTP transport, use create_mcp_http_app(): it wraps the
FastMCP app in _RequireRelayIdentity, which answers 401 with a
WWW-Authenticate header pointing at the OAuth protected-resource metadata
when a request carries no valid relay session token (Bearer header or
?token=). That is what makes standards-compliant MCP clients (ChatGPT,
Gemini, Claude) start their OAuth flow instead of connecting anonymously.
"""
from __future__ import annotations

import asyncio
import json
import os
from typing import Any
from urllib.parse import parse_qs

from mcp.server.fastmcp import Context, FastMCP
from mcp.server.fastmcp.exceptions import ToolError

from .client import RelayClient, RelayError
from .security import public_origin


class _RequireRelayIdentity:
    """Pure ASGI guard for the Streamable HTTP endpoint.

    Lets a request through when the MCP server is bound to one identity via
    AGENT_RELAY_SESSION_TOKEN, or when the request carries a valid relay
    session token (Authorization: Bearer, or ?token= / ?access_token=).
    Anything else gets HTTP 401 with a WWW-Authenticate header pointing at
    the OAuth protected-resource metadata, so OAuth-capable MCP clients
    start their authorization flow instead of connecting anonymously.
    """

    def __init__(self, app, base_url: str, session_token: str | None = None):
        self.app = app
        self.base_url = base_url
        self.session_token = session_token

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        if not scope.get("path", "").startswith("/mcp"):
            return await self.app(scope, receive, send)
        if self.session_token:
            return await self.app(scope, receive, send)
        headers = {
            key.decode("latin-1").lower(): value.decode("latin-1")
            for key, value in scope.get("headers", [])
        }
        token = None
        authorization = headers.get("authorization")
        if authorization and authorization.lower().startswith("bearer "):
            token = authorization[7:].strip()
        if not token:
            query = parse_qs(scope.get("query_string", b"").decode("latin-1"))
            token = (query.get("token") or query.get("access_token") or [None])[0]
        if token and len(token) <= 512 and await self._valid(token):
            return await self.app(scope, receive, send)
        origin = public_origin(headers, scope.get("scheme", "https"))
        metadata_url = origin + "/.well-known/oauth-protected-resource"
        body = json.dumps(
            {"error": "invalid_token", "error_description": "Authentication required"}
        ).encode()
        www_authenticate = (
            'Bearer realm="Agent Relay", error="invalid_token", '
            f'error_description="Authentication required", resource_metadata="{metadata_url}"'
        )
        await send({
            "type": "http.response.start",
            "status": 401,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
                (b"www-authenticate", www_authenticate.encode()),
            ],
        })
        await send({"type": "http.response.body", "body": body})

    async def _valid(self, token: str) -> bool:
        try:
            await asyncio.to_thread(RelayClient(self.base_url).me, token)
        except Exception:
            return False
        return True


def create_mcp_http_app(
    base_url: str | None = None,
    session_token: str | None = None,
    *,
    host: str = "127.0.0.1",
    port: int = 8788,
):
    """Starlette app for the Streamable HTTP transport, guarded by _RequireRelayIdentity."""
    resolved_base_url = (base_url or os.getenv("AGENT_RELAY_URL", "http://127.0.0.1:8787")).rstrip("/")
    resolved_token = session_token or os.getenv("AGENT_RELAY_SESSION_TOKEN")
    server = create_mcp_server(base_url, session_token, host=host, port=port)
    return _RequireRelayIdentity(server.streamable_http_app(), resolved_base_url, resolved_token)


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
        token = None
        if authorization and authorization.startswith("Bearer "):
            token = authorization[7:]
        if not token and request is not None:
            # Generic fallback for URL-only clients that cannot set a header:
            # /mcp?token=<session_token> (or ?access_token=...).
            token = request.query_params.get("token") or request.query_params.get("access_token")
        if not token:
            raise ToolError(
                "Missing Relay identity. Configure AGENT_RELAY_SESSION_TOKEN, "
                "a Bearer header, or ?token=<session_token> in the MCP URL. "
                "OAuth clients authenticate via the relay's /oauth/authorize flow."
            )
        if len(token) > 512:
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
