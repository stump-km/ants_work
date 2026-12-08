from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import socket
import threading
import time
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient
from mcp import ClientSession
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


def pkce_pair():
    verifier = "test-verifier-" + "v" * 29  # 43 chars, PKCE-safe alphabet
    challenge = base64.urlsafe_b64encode(
        hashlib.sha256(verifier.encode("ascii")).digest()
    ).rstrip(b"=").decode("ascii")
    return verifier, challenge


@pytest.fixture()
def ctx(tmp_path):
    app = create_app(str(tmp_path / "relay.db"), "test-admin")
    with TestClient(app) as client:
        response = client.post(
            "/subjects",
            headers={"X-Admin-Token": "test-admin"},
            json={"subject_id": "chatgpt", "kind": "agent", "display_name": "ChatGPT"},
        )
        assert response.status_code == 201, response.text
        yield {"client": client, "confirmation": response.json()["confirmation"]}


def register_client(client, redirect_uri="https://chatgpt.com/connector_platform_oauth_redirect"):
    response = client.post(
        "/oauth/register",
        json={"redirect_uris": [redirect_uri], "client_name": "ChatGPT"},
    )
    assert response.status_code == 201, response.text
    return response.json()["client_id"], redirect_uri


def authorize(client, client_id, redirect_uri, confirmation, subject_id="chatgpt"):
    verifier, challenge = pkce_pair()
    form_page = client.get(
        "/oauth/authorize",
        params={
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "state": "state-123",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        },
    )
    assert form_page.status_code == 200, form_page.text
    assert "subject_id" in form_page.text and "confirmation" in form_page.text
    assert "Requesting client:" in form_page.text and "ChatGPT" in form_page.text
    response = client.post(
        "/oauth/authorize",
        data={
            "subject_id": subject_id,
            "confirmation": confirmation,
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "state": "state-123",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        },
        follow_redirects=False,
    )
    return response, verifier


def exchange_code(client, client_id, redirect_uri, code, verifier):
    return client.post(
        "/oauth/token",
        data={
            "grant_type": "authorization_code",
            "code": code,
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "code_verifier": verifier,
        },
    )


def code_from_redirect(response):
    assert response.status_code == 302, response.text
    location = urlparse(response.headers["location"])
    query = parse_qs(location.query)
    assert query["state"] == ["state-123"]
    return query["code"][0]


def test_oauth_discovery_documents(ctx):
    client = ctx["client"]
    server = client.get("/.well-known/oauth-authorization-server").json()
    assert server["issuer"] == "http://testserver"
    assert server["authorization_endpoint"] == "http://testserver/oauth/authorize"
    assert server["token_endpoint"] == "http://testserver/oauth/token"
    assert server["registration_endpoint"] == "http://testserver/oauth/register"
    assert server["response_types_supported"] == ["code"]
    assert server["grant_types_supported"] == ["authorization_code"]
    assert server["code_challenge_methods_supported"] == ["S256"]
    assert "relay" in server["scopes_supported"]
    resource = client.get("/.well-known/oauth-protected-resource").json()
    assert resource["resource"] == "http://testserver/mcp"
    assert resource["authorization_servers"] == ["http://testserver"]
    assert "relay" in resource["scopes_supported"]
    assert "header" in resource["bearer_methods_supported"]


def test_oauth_full_flow_returns_working_bearer_token(ctx):
    client = ctx["client"]
    client_id, redirect_uri = register_client(client)
    response, verifier = authorize(client, client_id, redirect_uri, ctx["confirmation"])
    code = code_from_redirect(response)
    token_response = exchange_code(client, client_id, redirect_uri, code, verifier)
    assert token_response.status_code == 200, token_response.text
    body = token_response.json()
    assert body["token_type"] == "Bearer" and body["access_token"]
    me = client.get(
        "/sessions/me", headers={"Authorization": f"Bearer {body['access_token']}"}
    )
    assert me.status_code == 200, me.text
    assert me.json()["subject_id"] == "chatgpt"
    assert me.json()["agent_id"] == "chatgpt"


def test_oauth_pkce_mismatch_and_code_reuse_rejected(ctx):
    client = ctx["client"]
    client_id, redirect_uri = register_client(client)
    response, verifier = authorize(client, client_id, redirect_uri, ctx["confirmation"])
    code = code_from_redirect(response)
    bad = exchange_code(client, client_id, redirect_uri, code, "wrong-verifier-" + "v" * 28)
    assert bad.status_code == 400
    assert bad.json()["error"] == "invalid_grant"
    good = exchange_code(client, client_id, redirect_uri, code, verifier)
    assert good.status_code == 200, good.text
    reused = exchange_code(client, client_id, redirect_uri, code, verifier)
    assert reused.status_code == 400
    assert reused.json()["error"] == "invalid_grant"


def test_oauth_wrong_confirmation_rejected(ctx):
    client = ctx["client"]
    client_id, redirect_uri = register_client(client)
    response, _verifier = authorize(client, client_id, redirect_uri, "wrong-confirmation")
    assert response.status_code == 401
    assert "confirmation failed" in response.text.lower()


def test_oauth_register_requires_valid_redirect_uris(ctx):
    client = ctx["client"]
    assert client.post("/oauth/register", json={"redirect_uris": []}).status_code == 400
    assert client.post("/oauth/register", json={"redirect_uris": ["not-a-url"]}).status_code == 400
    assert client.post("/oauth/register", json={}).status_code == 400


@pytest.fixture()
def live(tmp_path):
    rest_port, mcp_port = free_port(), free_port()
    rest_url = f"http://127.0.0.1:{rest_port}"
    rest_app = create_app(f"{tmp_path}/relay.db", "test-admin-token")
    mcp_app = create_mcp_http_app(rest_url, host="127.0.0.1", port=mcp_port)
    rest_server = uvicorn.Server(uvicorn.Config(rest_app, host="127.0.0.1", port=rest_port, log_level="error"))
    mcp_server = uvicorn.Server(uvicorn.Config(mcp_app, host="127.0.0.1", port=mcp_port, log_level="error"))
    threads = [threading.Thread(target=server.run, daemon=True) for server in (rest_server, mcp_server)]
    for thread in threads:
        thread.start()
    wait_port(rest_port)
    wait_port(mcp_port)
    try:
        with httpx.Client(base_url=rest_url, headers={"X-Admin-Token": "test-admin-token"}, trust_env=False) as api:
            subject = api.post(
                "/subjects",
                json={"subject_id": "chatgpt", "kind": "agent", "display_name": "ChatGPT"},
            ).json()
        yield {
            "rest_url": rest_url,
            "mcp_url": f"http://127.0.0.1:{mcp_port}/mcp",
            "confirmation": subject["confirmation"],
        }
    finally:
        for server in (mcp_server, rest_server):
            server.should_exit = True
        for thread in threads:
            thread.join(timeout=5)


def oauth_token_live(rest_url, confirmation):
    with httpx.Client(base_url=rest_url, trust_env=False) as api:
        client_id = api.post(
            "/oauth/register",
            json={"redirect_uris": ["https://chatgpt.com/connector_platform_oauth_redirect"]},
        ).json()["client_id"]
        verifier, challenge = pkce_pair()
        redirect_uri = "https://chatgpt.com/connector_platform_oauth_redirect"
        auth = api.post(
            "/oauth/authorize",
            data={
                "subject_id": "chatgpt",
                "confirmation": confirmation,
                "client_id": client_id,
                "redirect_uri": redirect_uri,
                "state": "state-123",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        code = parse_qs(urlparse(auth.headers["location"]).query)["code"][0]
        token = api.post(
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "code": code,
                "client_id": client_id,
                "redirect_uri": redirect_uri,
                "code_verifier": verifier,
            },
        ).json()["access_token"]
    return token


def test_mcp_unauthenticated_gets_401_with_metadata(live):
    initialize = {
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                   "clientInfo": {"name": "probe", "version": "1"}},
    }
    with httpx.Client(trust_env=False) as probe:
        denied = probe.post(
            live["mcp_url"], json=initialize,
            headers={"Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
        )
        assert denied.status_code == 401, denied.text
        www_auth = denied.headers.get("www-authenticate", "")
        assert "resource_metadata=" in www_auth
        assert "/.well-known/oauth-protected-resource" in www_auth
        assert denied.json()["error"] == "invalid_token"
        stream = probe.get(live["mcp_url"], headers={"Accept": "text/event-stream"})
        assert stream.status_code == 401


def test_mcp_oauth_bearer_token_whoami(live):
    token = oauth_token_live(live["rest_url"], live["confirmation"])

    async def exercise():
        async with (
            streamable_http_client(
                live["mcp_url"],
                http_client=httpx.AsyncClient(headers={"Authorization": f"Bearer {token}"}, trust_env=False),
            ) as (read, write, _),
            ClientSession(read, write) as session,
        ):
            await session.initialize()
            result = await session.call_tool("relay_whoami")
            assert not result.isError, result
            assert result.structuredContent["agent_id"] == "chatgpt"

    asyncio.run(exercise())


def test_mcp_token_query_param_is_rejected(live):
    token = oauth_token_live(live["rest_url"], live["confirmation"])

    with httpx.Client(trust_env=False) as probe:
        denied = probe.post(
            live["mcp_url"] + f"?token={token}",
            json={"jsonrpc": "2.0", "id": 1, "method": "initialize",
                  "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                             "clientInfo": {"name": "probe", "version": "1"}}},
            headers={"Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
        )
    assert denied.status_code == 401


def test_oauth_registration_rate_limit(ctx):
    client = ctx["client"]
    for _ in range(20):
        response = client.post("/oauth/register", json={
            "redirect_uris": ["https://chatgpt.com/connector_platform_oauth_redirect"],
        })
        assert response.status_code == 201
    limited = client.post("/oauth/register", json={
        "redirect_uris": ["https://chatgpt.com/connector_platform_oauth_redirect"],
    })
    assert limited.status_code == 429
