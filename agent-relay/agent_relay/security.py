from __future__ import annotations

import hashlib
import hmac
import os
import secrets
from collections.abc import Mapping


def new_token() -> str:
    return secrets.token_urlsafe(32)


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def token_matches(token: str, expected_hash: str) -> bool:
    return hmac.compare_digest(token_hash(token), expected_hash)


def public_origin(headers: Mapping[str, str], scheme: str = "https") -> str:
    """Public origin of this relay as seen by the client.

    Prefers the AGENT_RELAY_PUBLIC_URL override, then the X-Forwarded-*
    headers Caddy sets, then the request Host. Used only for OAuth discovery
    documents and WWW-Authenticate metadata URLs, never for auth decisions.
    """
    env_origin = os.environ.get("AGENT_RELAY_PUBLIC_URL")
    if env_origin:
        return env_origin.rstrip("/")
    lowered = {key.lower(): value for key, value in headers.items()}
    host = lowered.get("x-forwarded-host") or lowered.get("host")
    if not host:
        return "https://relay.kgoosebeer.space:8443"
    proto = lowered.get("x-forwarded-proto") or scheme or "https"
    return f"{proto}://{host}".rstrip("/")
