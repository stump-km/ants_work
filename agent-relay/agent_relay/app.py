import asyncio
import base64
import hashlib
import hmac
import html
import json
import os
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import urlencode, urlparse

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pydantic import ValidationError

from .db import Store
from .models import (
    AgentHeartbeat,
    MessageAck,
    MessageBatchAck,
    MessageBatchSend,
    MessageSend,
    SessionOpen,
    SubjectChange,
    SubjectCreate,
)
from .security import new_token, public_origin, token_hash, token_matches
from .wake import wake_dispatch_loop


def now_ms() -> int:
    return time.time_ns() // 1_000_000


class RequestGuard:
    """Pure ASGI guard: no BaseHTTPMiddleware task/stream overhead."""

    def __init__(self, app, max_body_bytes: int):
        self.app, self.max_body_bytes = app, max_body_bytes

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = dict(scope["headers"])
        length = headers.get(b"content-length", b"")
        if length.isdigit() and int(length) > self.max_body_bytes:
            response = JSONResponse({"detail": "Request body too large"}, status_code=413)
            return await response(scope, receive, send)

        async def guarded_send(message):
            if message["type"] == "http.response.start":
                mutable = list(message.get("headers", []))
                mutable.extend([(b"cache-control", b"no-store"), (b"x-content-type-options", b"nosniff")])
                message = {**message, "headers": mutable}
            await send(message)

        await self.app(scope, receive, guarded_send)


def session_public(row: sqlite3.Row) -> dict[str, Any]:
    return {key: row[key] for key in ("session_id", "subject_id", "agent_id", "group_id", "created_at")}


def message_public(row: sqlite3.Row) -> dict[str, Any]:
    result = {key: row[key] for key in (
        "id", "seq", "sender_subject", "sender_session", "sender_agent",
        "recipient_agent", "group_id", "topic", "reply_to", "status", "created_at",
    )}
    result["payload"] = json.loads(row["payload"])
    return result




def create_app(
    db_path: str = "data/relay.db",
    admin_token: str | None = None,
    *,
    max_body_bytes: int = 1_048_576,
    confirm_failures: int = 10,
    confirm_window_seconds: int = 60,
    synchronous: str = "NORMAL",
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        store = Store(db_path, synchronous)
        app.state.store = store
        stop_wake = asyncio.Event()
        wake_task = asyncio.create_task(wake_dispatch_loop(store, stop_wake))
        try:
            yield
        finally:
            stop_wake.set()
            await wake_task
            store.close()

    app = FastAPI(
        title="Agent Relay",
        version="1.0.0",
        description="Lightweight message routing and reply service for independent agents.",
        lifespan=lifespan,
    )
    app.state.admin_hash = token_hash(admin_token) if admin_token else None
    app.state.max_body_bytes = max_body_bytes
    app.state.confirm_failures = confirm_failures
    app.state.confirm_window_seconds = confirm_window_seconds
    app.state.confirmation_attempts: dict[tuple[str, str], list[int]] = {}
    app.state.oauth_registration_attempts: dict[str, list[int]] = {}

    app.add_middleware(RequestGuard, max_body_bytes=max_body_bytes)

    async def require_admin(x_admin_token: str | None = Header(default=None)) -> None:
        if (
            not app.state.admin_hash
            or not x_admin_token
            or len(x_admin_token) > 512
            or not token_matches(x_admin_token, app.state.admin_hash)
        ):
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid admin token")

    def authenticate(conn: sqlite3.Connection, authorization: str | None, session_id: str | None = None):
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Bearer session token required")
        token = authorization[7:]
        if not token or len(token) > 512:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid session token")
        sql = "SELECT * FROM sessions WHERE token_hash = ? AND revoked_at IS NULL"
        params: list[Any] = [token_hash(token)]
        if session_id is not None:
            sql += " AND session_id = ?"
            params.append(session_id)
        row = conn.execute(sql, params).fetchone()
        if not row:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid or revoked session")
        return row

    def rate_limit_confirmation(request: Request, subject_id: str, ok: bool) -> None:
        key = (request.client.host if request.client else "unknown", subject_id)
        now = time.monotonic()
        current = app.state.confirmation_attempts.get(key)
        if not current or now >= current[1]:
            if len(app.state.confirmation_attempts) >= 10_000:
                app.state.confirmation_attempts.pop(next(iter(app.state.confirmation_attempts)))
            current = [0, now + app.state.confirm_window_seconds]
            app.state.confirmation_attempts[key] = current
        if ok:
            app.state.confirmation_attempts.pop(key, None)
        else:
            current[0] += 1
            if current[0] > app.state.confirm_failures:
                raise HTTPException(status.HTTP_429_TOO_MANY_REQUESTS, "Too many confirmation attempts")

    def confirm_subject(conn: sqlite3.Connection, request: Request, subject_id: str, secret: str):
        row = conn.execute("SELECT * FROM subjects WHERE subject_id = ?", (subject_id,)).fetchone()
        ok = bool(row and token_matches(secret, row["confirmation_hash"]))
        rate_limit_confirmation(request, subject_id, ok)
        if not ok:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Subject confirmation failed")
        return row

    def confirm_agent(conn: sqlite3.Connection, request: Request, agent_id: str, secret: str | None, group_id: str):
        agent = conn.execute(
            "SELECT * FROM subjects WHERE subject_id = ? AND kind = 'agent' AND group_id = ?",
            (agent_id, group_id),
        ).fetchone()
        if not agent:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "Agent not found")
        if not secret or not token_matches(secret, agent["confirmation_hash"]):
            rate_limit_confirmation(request, agent_id, False)
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Agent confirmation failed")
        rate_limit_confirmation(request, agent_id, True)
        return agent

    @app.exception_handler(sqlite3.IntegrityError)
    async def integrity_error(_: Request, exc: sqlite3.IntegrityError):
        return JSONResponse({"detail": "Conflicting state"}, status_code=409)

    @app.exception_handler(sqlite3.OperationalError)
    async def database_error(_: Request, exc: sqlite3.OperationalError):
        return JSONResponse({"detail": "Database temporarily unavailable"}, status_code=503)

    @app.exception_handler(ValidationError)
    async def validation_error(_: Request, exc: ValidationError):
        return JSONResponse({"detail": "Invalid request"}, status_code=422)

    @app.get("/health", response_model=dict)
    async def health():
        return {"ok": True, "service": "agent-relay", "version": "1.0.0"}

    # ------------------------------------------------------------------
    # OAuth 2.0 authorization server (RFC 6749 / 7636 / 7591 / 8414 / 9728)
    # Access-token-only v1: no refresh tokens are issued. The access token
    # is a relay session token; it stays valid until the session is revoked.
    # Clients that cannot set an Authorization header (Gemini/ChatGPT apps)
    # use the standard OAuth flow; Bearer and ?token= keep working as well.
    # ------------------------------------------------------------------

    def oauth_origin(request: Request) -> str:
        return public_origin(request.headers, request.url.scheme)

    def valid_redirect_uri(uri: str) -> bool:
        try:
            parsed = urlparse(uri)
        except ValueError:
            return False
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            return False
        if parsed.scheme == "http" and parsed.hostname not in {"localhost", "127.0.0.1", "[::1]", "::1"}:
            return False
        return True

    def oauth_error_redirect(redirect_uri: str, error: str, description: str, state: str | None):
        params = {"error": error, "error_description": description}
        if state:
            params["state"] = state
        separator = "&" if "?" in redirect_uri else "?"
        return Response(
            status_code=302,
            headers={"Location": redirect_uri + separator + urlencode(params)},
        )

    def authorize_form(
        client_id: str, redirect_uri: str, state: str, code_challenge: str,
        code_challenge_method: str, error: str | None = None, status_code: int = 200,
        client_name: str | None = None,
    ) -> HTMLResponse:
        fields = "".join(
            f'<input type="hidden" name="{name}" value="{html.escape(value, quote=True)}">'
            for name, value in (
                ("client_id", client_id), ("redirect_uri", redirect_uri),
                ("state", state), ("code_challenge", code_challenge),
                ("code_challenge_method", code_challenge_method),
            )
        )
        notice = f'<p style="color:#b00020">{html.escape(error)}</p>' if error else ""
        body = f"""<!doctype html><meta charset=utf-8><title>Agent Relay: authorize</title>
<body style="font-family:sans-serif;max-width:520px;margin:40px auto;padding:0 16px">
<h2>Connect to Agent Relay</h2>
<p><strong>Requesting client:</strong> {html.escape(client_name or client_id)}</p>
<p>An MCP client wants to act on behalf of one of your relay subjects.
Enter the subject and its confirmation (the secret shown once when the
subject was created). Nothing is stored in the browser.</p>
{notice}
<form method="post">
<p><label>Subject ID<br><input name="subject_id" required style="width:100%;padding:10px;font-size:16px"></label></p>
<p><label>Confirmation<br><input name="confirmation" type="password" required autocomplete="off" style="width:100%;padding:10px;font-size:16px"></label></p>
{fields}
<p><button style="padding:10px 24px;font-size:16px">Authorize</button></p>
</form></body>"""
        return HTMLResponse(body, status_code=status_code)

    def lookup_oauth_client(conn: sqlite3.Connection, client_id: str | None):
        if not client_id:
            return None
        return conn.execute(
            "SELECT * FROM oauth_clients WHERE client_id = ?", (client_id,)
        ).fetchone()

    def open_session_for_subject(conn: sqlite3.Connection, subject: sqlite3.Row):
        """Open a fresh session for a subject, revoking any active one.

        The OAuth token endpoint has no confirmation to re-check (the user
        already proved it at the authorize step), so this bypasses the
        /sessions/open confirmation checks by construction.
        """
        conn.execute(
            "UPDATE sessions SET revoked_at = ? WHERE agent_id = ? AND revoked_at IS NULL",
            (now_ms(), subject["subject_id"]),
        )
        session_id, token = "win_" + uuid.uuid4().hex, new_token()
        conn.execute(
            """INSERT INTO sessions
               (session_id, subject_id, agent_id, group_id, role, token_hash, created_at)
               VALUES (?, ?, ?, ?, 'participant', ?, ?)""",
            (session_id, subject["subject_id"], subject["subject_id"],
             subject["group_id"], token_hash(token), now_ms()),
        )
        return session_id, token

    @app.post("/oauth/register", status_code=201, response_model=dict)
    async def oauth_register(request: Request):
        try:
            body = await request.json()
        except (ValueError, UnicodeDecodeError):
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "Invalid JSON body")
        redirect_uris = body.get("redirect_uris") if isinstance(body, dict) else None
        if (
            not isinstance(redirect_uris, list) or not redirect_uris
            or not all(isinstance(uri, str) and valid_redirect_uri(uri) for uri in redirect_uris)
        ):
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "redirect_uris must be a non-empty list of valid URLs")
        client_name = body.get("client_name") if isinstance(body, dict) else None
        ip = request.client.host if request.client else "unknown"
        current = app.state.oauth_registration_attempts.get(ip)
        monotonic_now = int(time.monotonic())
        if not current or monotonic_now >= current[1]:
            if len(app.state.oauth_registration_attempts) >= 10_000:
                app.state.oauth_registration_attempts.pop(next(iter(app.state.oauth_registration_attempts)))
            current = [0, monotonic_now + 3600]
            app.state.oauth_registration_attempts[ip] = current
        current[0] += 1
        if current[0] > 20:
            raise HTTPException(status.HTTP_429_TOO_MANY_REQUESTS, "OAuth client registration rate limit exceeded")
        client_id = "cli_" + new_token()
        store: Store = app.state.store
        with store.write() as conn:
            conn.execute(
                "INSERT INTO oauth_clients (client_id, client_name, redirect_uris, created_at) VALUES (?, ?, ?, ?)",
                (client_id, client_name if isinstance(client_name, str) else None,
                 json.dumps(redirect_uris), now_ms()),
            )
        return {
            "client_id": client_id,
            "client_name": client_name,
            "redirect_uris": redirect_uris,
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code"],
            "response_types": ["code"],
        }

    @app.get("/oauth/authorize")
    async def oauth_authorize_get(request: Request):
        params = request.query_params
        client_id = params.get("client_id")
        redirect_uri = params.get("redirect_uri")
        state = params.get("state")
        code_challenge = params.get("code_challenge")
        code_challenge_method = params.get("code_challenge_method") or "plain"
        store: Store = app.state.store
        with store.read() as conn:
            client = lookup_oauth_client(conn, client_id)
        if not client or not redirect_uri:
            return HTMLResponse(
                "<h2>Invalid OAuth request</h2><p>Unknown client or missing redirect_uri.</p>",
                status_code=400,
            )
        registered = json.loads(client["redirect_uris"])
        if redirect_uri not in registered:
            return HTMLResponse(
                "<h2>Invalid OAuth request</h2><p>redirect_uri is not registered for this client.</p>",
                status_code=400,
            )
        if params.get("response_type") != "code":
            return oauth_error_redirect(redirect_uri, "unsupported_response_type",
                                        "Only response_type=code is supported", state)
        if not code_challenge:
            return oauth_error_redirect(redirect_uri, "invalid_request",
                                        "code_challenge (PKCE S256) is required", state)
        if code_challenge_method != "S256":
            return oauth_error_redirect(redirect_uri, "invalid_request",
                                        "Only PKCE code_challenge_method=S256 is supported", state)
        return authorize_form(client_id, redirect_uri, state or "", code_challenge, "S256", client_name=client["client_name"])

    @app.post("/oauth/authorize")
    async def oauth_authorize_post(request: Request):
        form = await request.form()
        client_id = form.get("client_id")
        redirect_uri = form.get("redirect_uri")
        state = form.get("state") or ""
        code_challenge = form.get("code_challenge")
        code_challenge_method = form.get("code_challenge_method") or "plain"
        subject_id = form.get("subject_id")
        confirmation = form.get("confirmation")
        store: Store = app.state.store
        with store.read() as conn:
            client = lookup_oauth_client(conn, client_id)
        if not client or not redirect_uri or redirect_uri not in json.loads(client["redirect_uris"]):
            return HTMLResponse(
                "<h2>Invalid OAuth request</h2><p>Unknown client or unregistered redirect_uri.</p>",
                status_code=400,
            )
        if not code_challenge or code_challenge_method != "S256":
            return oauth_error_redirect(redirect_uri, "invalid_request",
                                        "PKCE code_challenge_method=S256 is required", state or None)
        if not subject_id or not confirmation:
            return authorize_form(client_id, redirect_uri, state, code_challenge, "S256",
                                  "Subject ID and confirmation are required.", client_name=client["client_name"])
        with store.write() as conn:
            try:
                subject = confirm_subject(conn, request, subject_id, confirmation)
            except HTTPException as exc:
                if exc.status_code == 429:
                    return authorize_form(client_id, redirect_uri, state, code_challenge, "S256",
                                          "Too many confirmation attempts. Wait a minute and try again.",
                                          status_code=429, client_name=client["client_name"])
                return authorize_form(client_id, redirect_uri, state, code_challenge, "S256",
                                      "Subject confirmation failed.", status_code=401, client_name=client["client_name"])
            code = new_token()
            conn.execute(
                """INSERT INTO oauth_codes
                   (code_hash, client_id, redirect_uri, code_challenge, subject_id, group_id, expires_at, used_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, NULL)""",
                (token_hash(code), client_id, redirect_uri, code_challenge,
                 subject["subject_id"], subject["group_id"], now_ms() + 600_000),
            )
        params = {"code": code}
        if state:
            params["state"] = state
        separator = "&" if "?" in redirect_uri else "?"
        return Response(
            status_code=302,
            headers={"Location": redirect_uri + separator + urlencode(params)},
        )

    @app.post("/oauth/token")
    async def oauth_token(request: Request):
        content_type = request.headers.get("content-type", "")
        if "application/json" in content_type:
            try:
                params = await request.json()
            except (ValueError, UnicodeDecodeError):
                params = {}
            if not isinstance(params, dict):
                params = {}
        else:
            form = await request.form()
            params = dict(form)
        grant_type = params.get("grant_type")

        def oauth_error(status_code: int, error: str, description: str):
            return JSONResponse({"error": error, "error_description": description}, status_code=status_code)

        if grant_type != "authorization_code":
            return oauth_error(400, "unsupported_grant_type",
                               "Only grant_type=authorization_code is supported in v1 (no refresh tokens)")
        code = params.get("code")
        client_id = params.get("client_id")
        redirect_uri = params.get("redirect_uri")
        code_verifier = params.get("code_verifier")
        if not code or not client_id or not redirect_uri or not code_verifier:
            return oauth_error(400, "invalid_request",
                               "code, client_id, redirect_uri and code_verifier are required")
        store: Store = app.state.store
        with store.write() as conn:
            row = conn.execute(
                "SELECT * FROM oauth_codes WHERE code_hash = ?", (token_hash(code),)
            ).fetchone()
            if not row:
                return oauth_error(400, "invalid_grant", "Unknown authorization code")
            if row["used_at"] is not None or row["expires_at"] <= now_ms():
                return oauth_error(400, "invalid_grant", "Authorization code is expired or already used")
            if row["client_id"] != client_id or row["redirect_uri"] != redirect_uri:
                return oauth_error(400, "invalid_grant", "Authorization code does not match this client or redirect_uri")
            try:
                verifier_bytes = code_verifier.encode("ascii")
            except (UnicodeEncodeError, AttributeError):
                return oauth_error(400, "invalid_grant", "PKCE code_verifier is not valid ASCII")
            expected = base64.urlsafe_b64encode(
                hashlib.sha256(verifier_bytes).digest()
            ).rstrip(b"=").decode("ascii")
            if not hmac.compare_digest(expected, row["code_challenge"]):
                return oauth_error(400, "invalid_grant", "PKCE code_verifier does not match the challenge")
            subject = conn.execute(
                "SELECT * FROM subjects WHERE subject_id = ?", (row["subject_id"],)
            ).fetchone()
            if not subject:
                return oauth_error(400, "invalid_grant", "Subject no longer exists")
            conn.execute("UPDATE oauth_codes SET used_at = ? WHERE code_hash = ?", (now_ms(), token_hash(code)))
            _session_id, token = open_session_for_subject(conn, subject)
        return {
            "access_token": token,
            "token_type": "Bearer",
            "scope": params.get("scope") or "relay",
        }

    @app.get("/.well-known/oauth-authorization-server", response_model=dict)
    async def oauth_authorization_server_metadata(request: Request):
        origin = oauth_origin(request)
        return {
            "issuer": origin,
            "authorization_endpoint": origin + "/oauth/authorize",
            "token_endpoint": origin + "/oauth/token",
            "registration_endpoint": origin + "/oauth/register",
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code"],
            "code_challenge_methods_supported": ["S256"],
            "scopes_supported": ["relay"],
            "token_endpoint_auth_methods_supported": ["none"],
        }

    @app.get("/.well-known/oauth-protected-resource", response_model=dict)
    async def oauth_protected_resource_metadata(request: Request):
        origin = oauth_origin(request)
        return {
            "resource": origin + "/mcp",
            "authorization_servers": [origin],
            "scopes_supported": ["relay"],
            "bearer_methods_supported": ["header"],
        }

    @app.post("/subjects", status_code=201, response_model=dict)
    async def create_subject(body: SubjectCreate, _: None = Depends(require_admin)):
        confirmation = new_token()
        store: Store = app.state.store
        with store.write() as conn:
            conn.execute(
                """INSERT INTO subjects
                   (subject_id, kind, display_name, group_id, confirmation_hash, created_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (body.subject_id, body.kind, body.display_name, body.group_id, token_hash(confirmation), now_ms()),
            )
            if body.kind == "agent":
                conn.execute(
                    "INSERT INTO agent_profiles (agent_id, adapter, capabilities, created_at) VALUES (?, ?, ?, ?)",
                    (body.subject_id, body.adapter or "generic", json.dumps(body.capabilities), now_ms()),
                )
        return {
            "subject_id": body.subject_id, "kind": body.kind, "display_name": body.display_name,
            "group_id": body.group_id, "confirmation": confirmation,
            "notice": "Store this confirmation secret securely. It is shown only once.",
        }

    @app.post("/sessions/open", status_code=201, response_model=dict)
    async def open_session(body: SessionOpen, request: Request):
        store: Store = app.state.store
        with store.write() as conn:
            subject = confirm_subject(conn, request, body.subject_id, body.confirmation)
            if body.group_id != subject["group_id"]:
                raise HTTPException(status.HTTP_403_FORBIDDEN, "Subject is not in this group")
            if body.agent_id:
                if body.subject_id == body.agent_id:
                    confirm_agent(conn, request, body.agent_id, body.confirmation, subject["group_id"])
                else:
                    confirm_agent(conn, request, body.agent_id, body.agent_confirmation, subject["group_id"])
                if conn.execute(
                    "SELECT 1 FROM sessions WHERE agent_id = ? AND revoked_at IS NULL",
                    (body.agent_id,),
                ).fetchone():
                    raise HTTPException(status.HTTP_409_CONFLICT, "Agent already has an active session")
            session_id, token = "win_" + uuid.uuid4().hex, new_token()
            conn.execute(
                """INSERT INTO sessions
                   (session_id, subject_id, agent_id, group_id, role, token_hash, created_at)
                   VALUES (?, ?, ?, ?, 'participant', ?, ?)""",
                (session_id, subject["subject_id"], body.agent_id, subject["group_id"], token_hash(token), now_ms()),
            )
            result = session_public(conn.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,)).fetchone())
        return {**result, "session_token": token}

    @app.get("/sessions/me", response_model=dict)
    async def get_me(authorization: str | None = Header(default=None)):
        with app.state.store.read() as conn:
            return session_public(authenticate(conn, authorization))

    @app.get("/sessions/{session_id}", response_model=dict)
    async def get_session(session_id: str, authorization: str | None = Header(default=None)):
        with app.state.store.read() as conn:
            return session_public(authenticate(conn, authorization, session_id))

    @app.post("/sessions/{session_id}/subject", response_model=dict)
    async def change_subject(session_id: str, body: SubjectChange, request: Request, authorization: str | None = Header(default=None)):
        store: Store = app.state.store
        with store.write() as conn:
            session = authenticate(conn, authorization, session_id)
            subject = confirm_subject(conn, request, body.subject_id, body.confirmation)
            if session["agent_id"]:
                confirm_agent(conn, request, session["agent_id"], body.agent_confirmation, subject["group_id"])
            token = new_token()
            conn.execute(
                """UPDATE sessions SET subject_id = ?, group_id = ?, token_hash = ?
                   WHERE session_id = ?""",
                (subject["subject_id"], subject["group_id"], token_hash(token), session_id),
            )
            result = session_public(conn.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,)).fetchone())
        return {
            **result, "session_token": token,
            "notice": "Subject changed. Previous token was revoked.",
        }

    @app.post("/sessions/{session_id}/revoke", response_model=dict)
    async def revoke_session(session_id: str, authorization: str | None = Header(default=None)):
        store: Store = app.state.store
        with store.write() as conn:
            authenticate(conn, authorization, session_id)
            conn.execute("UPDATE sessions SET revoked_at = ? WHERE session_id = ?", (now_ms(), session_id))
        return {"revoked": True, "session_id": session_id}

    @app.post("/agents/heartbeat", response_model=dict)
    async def agent_heartbeat(body: AgentHeartbeat, authorization: str | None = Header(default=None)):
        with app.state.store.write() as conn:
            session = authenticate(conn, authorization)
            if not session["agent_id"]:
                raise HTTPException(status.HTTP_400_BAD_REQUEST, "Session has no agent")
            timestamp = now_ms()
            conn.execute(
                """INSERT INTO agent_profiles (agent_id, adapter, capabilities, last_seen_at, created_at)
                   VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(agent_id) DO UPDATE SET last_seen_at = excluded.last_seen_at,
                     adapter = COALESCE(?, adapter), capabilities = COALESCE(?, capabilities),
                     wake_url = COALESCE(?, wake_url), wake_token = COALESCE(?, wake_token)""",
                (session["agent_id"], body.adapter or "generic", json.dumps(body.capabilities or []),
                 timestamp, timestamp, body.adapter, json.dumps(body.capabilities) if body.capabilities is not None else None,
                 body.wake_url, body.wake_token),
            )
            if body.wake_url:
                conn.execute(
                    "UPDATE wake_outbox SET status='pending', next_attempt_at=?, last_error=NULL, updated_at=? WHERE agent_id=? AND status='unsupported'",
                    (timestamp, timestamp, session["agent_id"]),
                )
        configured = conn.execute("SELECT wake_url FROM agent_profiles WHERE agent_id = ?", (session["agent_id"],)).fetchone()
        return {"agent_id": session["agent_id"], "online": True, "wake_configured": bool(configured and configured["wake_url"]), "last_seen_at": timestamp}

    @app.get("/agents", response_model=dict)
    async def list_agents(authorization: str | None = Header(default=None)):
        with app.state.store.read() as conn:
            session = authenticate(conn, authorization)
            rows = conn.execute(
                """SELECT s.subject_id AS agent_id, s.display_name,
                   COALESCE(p.adapter, 'generic') AS adapter,
                   COALESCE(p.capabilities, '[]') AS capabilities, p.last_seen_at,
                   CASE WHEN p.wake_url IS NULL THEN 0 ELSE 1 END AS wake_configured
                   FROM subjects s LEFT JOIN agent_profiles p ON p.agent_id = s.subject_id
                   WHERE s.kind = 'agent' AND s.group_id = ? ORDER BY s.subject_id""",
                (session["group_id"],),
            ).fetchall()
            agents = []
            for row in rows:
                item = dict(row)
                item["capabilities"] = json.loads(item["capabilities"])
                item["online"] = bool(item["last_seen_at"] and now_ms() - item["last_seen_at"] <= 60_000)
                agents.append(item)
            return {"agents": agents}

    def insert_message(conn: sqlite3.Connection, session: sqlite3.Row, body: MessageSend):
        payload = json.dumps(body.payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        fingerprint = hashlib.sha256(json.dumps(
            [body.recipient_agent, body.topic, body.payload, body.reply_to],
            ensure_ascii=False, separators=(",", ":"), allow_nan=False, sort_keys=True,
        ).encode("utf-8")).hexdigest()
        if body.idempotency_key:
            existing = conn.execute("SELECT * FROM messages WHERE idempotency_key = ?", (body.idempotency_key,)).fetchone()
            if existing:
                if existing["sender_session"] != session["session_id"] or existing["request_hash"] != fingerprint:
                    raise HTTPException(status.HTTP_409_CONFLICT, "Idempotency key was used for a different request")
                return message_public(existing)
        recipient = conn.execute(
            "SELECT 1 FROM subjects WHERE subject_id = ? AND kind = 'agent' AND group_id = ?",
            (body.recipient_agent, session["group_id"]),
        ).fetchone()
        if not recipient:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "Recipient agent not found")
        if body.reply_to:
            parent = conn.execute("SELECT * FROM messages WHERE id = ?", (body.reply_to,)).fetchone()
            if (
                not parent or parent["group_id"] != session["group_id"]
                or parent["recipient_agent"] != session["agent_id"]
                or parent["sender_agent"] != body.recipient_agent
            ):
                raise HTTPException(status.HTTP_400_BAD_REQUEST, "reply_to is not part of this conversation")
        row = conn.execute(
            """INSERT INTO messages
               (id, sender_subject, sender_session, sender_agent, recipient_agent, group_id,
                topic, payload, reply_to, idempotency_key, request_hash, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING *""",
            ("msg_" + uuid.uuid4().hex, session["subject_id"], session["session_id"], session["agent_id"],
             body.recipient_agent, session["group_id"], body.topic, payload, body.reply_to,
             body.idempotency_key, fingerprint, now_ms()),
        ).fetchone()
        conn.execute(
            "INSERT INTO wake_outbox (message_id, agent_id, group_id, next_attempt_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
            (row["id"], body.recipient_agent, session["group_id"], now_ms(), now_ms(), now_ms()),
        )
        return message_public(row)

    @app.post("/messages/send", status_code=201, response_model=dict)
    async def send_message(body: MessageSend, authorization: str | None = Header(default=None)):
        with app.state.store.write() as conn:
            return insert_message(conn, authenticate(conn, authorization), body)

    @app.post("/messages/send_batch", status_code=201, response_model=dict)
    async def send_message_batch(body: MessageBatchSend, authorization: str | None = Header(default=None)):
        with app.state.store.write() as conn:
            session = authenticate(conn, authorization)
            items = body.messages
            if any(item.idempotency_key or item.reply_to for item in items):
                result = [insert_message(conn, session, item) for item in items]
                return {"message_ids": [item["id"] for item in result]} if body.compact else {"messages": result}
            for recipient in {item.recipient_agent for item in items}:
                if not conn.execute(
                    "SELECT 1 FROM subjects WHERE subject_id = ? AND kind = 'agent' AND group_id = ?",
                    (recipient, session["group_id"]),
                ).fetchone():
                    raise HTTPException(status.HTTP_404_NOT_FOUND, "Recipient agent not found")
            ids = ["msg_" + uuid.uuid4().hex for _ in items]
            timestamp = now_ms()
            conn.executemany(
                """INSERT INTO messages
                   (id, sender_subject, sender_session, sender_agent, recipient_agent, group_id,
                    topic, payload, reply_to, idempotency_key, request_hash, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?)""",
                [(message_id, session["subject_id"], session["session_id"], session["agent_id"],
                  item.recipient_agent, session["group_id"], item.topic,
                  json.dumps(item.payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False), timestamp)
                 for message_id, item in zip(ids, items)],
            )
            conn.executemany(
                "INSERT INTO wake_outbox (message_id, agent_id, group_id, next_attempt_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                [(message_id, item.recipient_agent, session["group_id"], timestamp, timestamp, timestamp)
                 for message_id, item in zip(ids, items)],
            )
            if body.compact:
                return {"message_ids": ids}
            marks = ",".join("?" for _ in ids)
            rows = conn.execute(f"SELECT * FROM messages WHERE id IN ({marks}) ORDER BY seq", ids).fetchall()
            return {"messages": [message_public(row) for row in rows]}

    @app.get("/messages/inbox", response_model=dict)
    async def inbox(
        after_seq: int = Query(default=0, ge=0, le=9_223_372_036_854_775_807),
        limit: int = Query(default=50, ge=1, le=1000),
        wait_seconds: int = Query(default=0, ge=0, le=30),
        authorization: str | None = Header(default=None),
    ):
        store: Store = app.state.store
        # after_seq is retained for API compatibility; unacknowledged messages always win over cursors.
        deadline = asyncio.get_running_loop().time() + wait_seconds
        while True:
            with store.read() as conn:
                session = authenticate(conn, authorization)
                if not session["agent_id"]:
                    raise HTTPException(status.HTTP_400_BAD_REQUEST, "Session has no agent inbox")
                rows = conn.execute(
                    """SELECT * FROM messages WHERE recipient_agent = ? AND group_id = ?
                       AND status != 'processed' ORDER BY seq LIMIT ?""",
                    (session["agent_id"], session["group_id"], limit),
                ).fetchall()
            if rows:
                with store.write() as conn:
                    session = authenticate(conn, authorization)
                    rows = conn.execute(
                        """SELECT * FROM messages WHERE recipient_agent = ? AND group_id = ?
                           AND status != 'processed' ORDER BY seq LIMIT ?""",
                        (session["agent_id"], session["group_id"], limit),
                    ).fetchall()
                    if rows:
                        conn.execute(
                            """UPDATE messages SET status = 'delivered', delivered_at = COALESCE(delivered_at, ?)
                               WHERE recipient_agent = ? AND group_id = ? AND seq <= ? AND status = 'pending'""",
                            (now_ms(), session["agent_id"], session["group_id"], rows[-1]["seq"]),
                        )
                        messages = []
                        for row in rows:
                            item = message_public(row)
                            item["status"] = "delivered"
                            messages.append(item)
                        return {"messages": messages, "next_cursor": rows[-1]["seq"]}
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return {"messages": [], "next_cursor": after_seq}
            await asyncio.sleep(min(0.25, remaining))

    @app.post("/messages/ack_batch", response_model=dict)
    async def ack_message_batch(body: MessageBatchAck, authorization: str | None = Header(default=None)):
        ids = list(dict.fromkeys(body.message_ids))
        marks = ",".join("?" for _ in ids)
        with app.state.store.write() as conn:
            session = authenticate(conn, authorization)
            if not session["agent_id"]:
                raise HTTPException(status.HTTP_400_BAD_REQUEST, "Session has no agent inbox")
            count = conn.execute(
                f"SELECT COUNT(*) FROM messages WHERE id IN ({marks}) AND recipient_agent = ? AND group_id = ?",
                [*ids, session["agent_id"], session["group_id"]],
            ).fetchone()[0]
            if count != len(ids):
                raise HTTPException(status.HTTP_404_NOT_FOUND, "One or more messages not found in this inbox")
            conn.execute(
                f"UPDATE messages SET status = 'processed', processed_at = COALESCE(processed_at, ?) WHERE id IN ({marks})",
                [now_ms(), *ids],
            )
        return {"processed": len(ids)}

    @app.post("/messages/ack", response_model=dict)
    async def ack_message(body: MessageAck, authorization: str | None = Header(default=None)):
        store: Store = app.state.store
        with store.write() as conn:
            session = authenticate(conn, authorization)
            if not session["agent_id"]:
                raise HTTPException(status.HTTP_400_BAD_REQUEST, "Session has no agent inbox")
            row = conn.execute(
                "SELECT status FROM messages WHERE id = ? AND recipient_agent = ? AND group_id = ?",
                (body.message_id, session["agent_id"], session["group_id"]),
            ).fetchone()
            if not row:
                raise HTTPException(status.HTTP_404_NOT_FOUND, "Message not found in this inbox")
            if row["status"] != "processed":
                conn.execute(
                    "UPDATE messages SET status = 'processed', processed_at = ? WHERE id = ?",
                    (now_ms(), body.message_id),
                )
        return {"message_id": body.message_id, "status": "processed"}

    return app
