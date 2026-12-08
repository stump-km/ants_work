from __future__ import annotations

import sqlite3
import threading
import time

import pytest
from fastapi.testclient import TestClient

from agent_relay.app import create_app


@pytest.fixture()
def ctx(tmp_path):
    app = create_app(str(tmp_path / "relay.db"), "test-admin")
    with TestClient(app) as client:
        relay = ClientContext(client)
        relay.app = app
        for subject, kind in (("user_01", "human"), ("user_02", "human"), ("agent_a", "agent"), ("agent_b", "agent")):
            relay.register(subject, kind)
        yield relay


class ClientContext:
    def __init__(self, client):
        self.client = client
        self.admin = {"X-Admin-Token": "test-admin"}
        self.confirmations = {}

    def register(self, subject_id, kind):
        response = self.client.post("/subjects", headers=self.admin, json={
            "subject_id": subject_id, "kind": kind, "display_name": subject_id,
        })
        assert response.status_code == 201, response.text
        self.confirmations[subject_id] = response.json()["confirmation"]

    def open(self, subject_id="user_01", agent_id="agent_a"):
        response = self.client.post("/sessions/open", json={
            "subject_id": subject_id,
            "confirmation": self.confirmations[subject_id],
            "agent_id": agent_id,
            "agent_confirmation": self.confirmations[agent_id] if agent_id else None,
        })
        assert response.status_code == 201, response.text
        return response.json()

    @staticmethod
    def auth(session):
        return {"Authorization": f"Bearer {session['session_token']}"}


def test_health_and_scope(ctx):
    assert ctx.client.get("/health").json() == {"ok": True, "service": "agent-relay", "version": "1.0.0"}
    paths = ["/tasks", "/tasks/wait", "/orchestrator", "/orchestrator/claim"]
    for path in paths:
        assert ctx.client.get(path).status_code == 404
        assert ctx.client.post(path).status_code == 404


def test_subject_confirmation_and_session_auth(ctx):
    assert ctx.client.post("/sessions/open", json={
        "subject_id": "user_01", "confirmation": "wrong", "agent_id": "agent_a",
    }).status_code == 401
    session = ctx.open()
    assert ctx.client.get("/agents", headers={"Authorization": "bEaReR " + session["session_token"]}).status_code == 200
    assert ctx.client.get(f"/sessions/{session['session_id']}").status_code == 401
    assert ctx.client.get(f"/sessions/{session['session_id']}", headers=ctx.auth(session)).json()["subject_id"] == "user_01"


def test_message_round_trip_reply_and_ack(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    sent = ctx.client.post("/messages/send", headers=ctx.auth(a), json={
        "recipient_agent": "agent_b", "topic": "chat.message", "payload": {"text": "hello"},
        "idempotency_key": "msg-001",
    })
    assert sent.status_code == 201, sent.text
    source = sent.json()
    inbox = ctx.client.get("/messages/inbox", headers=ctx.auth(b), params={"wait_seconds": 1}).json()
    assert inbox["messages"][0]["id"] == source["id"]
    reply = ctx.client.post("/messages/send", headers=ctx.auth(b), json={
        "recipient_agent": "agent_a", "topic": "chat.reply",
        "payload": {"text": "processed"}, "reply_to": source["id"],
    })
    assert reply.status_code == 201, reply.text
    assert reply.json()["reply_to"] == source["id"]
    assert ctx.client.post("/messages/ack", headers=ctx.auth(b), json={"message_id": source["id"]}).status_code == 200
    received = ctx.client.get("/messages/inbox", headers=ctx.auth(a)).json()["messages"]
    assert len(received) == 1 and received[0]["reply_to"] == source["id"]


def test_idempotent_send_and_conflict(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    body = {"recipient_agent": "agent_b", "topic": "ping", "payload": {"v": 1}, "idempotency_key": "once"}
    first = ctx.client.post("/messages/send", headers=ctx.auth(a), json=body)
    second = ctx.client.post("/messages/send", headers=ctx.auth(a), json=body)
    assert first.json()["id"] == second.json()["id"]
    body["payload"] = {"v": 2}
    assert ctx.client.post("/messages/send", headers=ctx.auth(a), json=body).status_code == 409
    assert len(ctx.client.get("/messages/inbox", headers=ctx.auth(b)).json()["messages"]) == 1


def test_agent_binding_and_one_active_session(ctx):
    assert ctx.client.post("/sessions/open", json={
        "subject_id": "user_01", "confirmation": ctx.confirmations["user_01"], "agent_id": "agent_a",
    }).status_code == 401
    first = ctx.open()
    duplicate = ctx.client.post("/sessions/open", json={
        "subject_id": "user_01", "confirmation": ctx.confirmations["user_01"],
        "agent_id": "agent_a", "agent_confirmation": ctx.confirmations["agent_a"],
    })
    assert duplicate.status_code == 409
    assert ctx.client.post(f"/sessions/{first['session_id']}/revoke", headers=ctx.auth(first)).status_code == 200
    assert ctx.client.get("/agents", headers=ctx.auth(first)).status_code == 401
    assert ctx.open()["session_id"] != first["session_id"]


def test_subject_switch_rotates_token(ctx):
    session = ctx.open()
    switched = ctx.client.post(f"/sessions/{session['session_id']}/subject", headers=ctx.auth(session), json={
        "subject_id": "user_02", "confirmation": ctx.confirmations["user_02"],
        "agent_confirmation": ctx.confirmations["agent_a"],
    })
    assert switched.status_code == 200, switched.text
    assert ctx.client.get("/agents", headers=ctx.auth(session)).status_code == 401
    assert ctx.client.get("/agents", headers=ctx.auth(switched.json())).status_code == 200


def test_reply_must_belong_to_conversation(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    source = ctx.client.post("/messages/send", headers=ctx.auth(a), json={
        "recipient_agent": "agent_b", "topic": "ping",
    }).json()
    assert ctx.client.post("/messages/send", headers=ctx.auth(b), json={
        "recipient_agent": "agent_a", "topic": "pong", "reply_to": source["id"],
    }).status_code == 201
    assert ctx.client.post("/messages/send", headers=ctx.auth(a), json={
        "recipient_agent": "agent_b", "topic": "invalid", "reply_to": source["id"],
    }).status_code == 400


def test_batch_send_and_ack_are_atomic(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    failed = ctx.client.post("/messages/send_batch", headers=ctx.auth(a), json={"messages": [
        {"recipient_agent": "agent_b", "topic": "ok"}, {"recipient_agent": "missing", "topic": "bad"},
    ]})
    assert failed.status_code == 404
    assert ctx.client.get("/messages/inbox", headers=ctx.auth(b)).json()["messages"] == []
    messages = ctx.client.post("/messages/send_batch", headers=ctx.auth(a), json={"messages": [
        {"recipient_agent": "agent_b", "topic": "one"}, {"recipient_agent": "agent_b", "topic": "two"},
    ]}).json()["messages"]
    assert ctx.client.post("/messages/ack_batch", headers=ctx.auth(b), json={
        "message_ids": [messages[0]["id"], "missing"],
    }).status_code == 404
    assert len(ctx.client.get("/messages/inbox", headers=ctx.auth(b)).json()["messages"]) == 2
    assert ctx.client.post("/messages/ack_batch", headers=ctx.auth(b), json={
        "message_ids": [item["id"] for item in messages],
    }).json() == {"processed": 2}


def test_group_isolation_and_unknown_recipient(ctx):
    foreign = ctx.client.post("/subjects", headers=ctx.admin, json={
        "subject_id": "foreign_agent", "kind": "agent", "display_name": "Foreign", "group_id": "other",
    }).json()
    foreign_session = ctx.client.post("/sessions/open", json={
        "subject_id": "foreign_agent", "confirmation": foreign["confirmation"],
        "agent_id": "foreign_agent", "group_id": "other",
    }).json()
    local = ctx.open()
    assert ctx.client.post("/messages/send", headers=ctx.auth(local), json={
        "recipient_agent": "foreign_agent", "topic": "ping",
    }).status_code == 404
    assert [item["agent_id"] for item in ctx.client.get("/agents", headers=ctx.auth(foreign_session)).json()["agents"]] == ["foreign_agent"]


def test_agent_heartbeat_and_online_status(ctx):
    a = ctx.open()
    assert ctx.client.post("/agents/heartbeat", headers=ctx.auth(a), json={
        "adapter": "mock", "capabilities": ["echo"],
    }).status_code == 200
    agents = ctx.client.get("/agents", headers=ctx.auth(a)).json()["agents"]
    agent = next(item for item in agents if item["agent_id"] == "agent_a")
    assert agent["online"] and agent["adapter"] == "mock" and agent["capabilities"] == ["echo"]
    assert not agent["wake_configured"]
    invalid = ctx.client.post("/agents/heartbeat", headers=ctx.auth(a), json={"wake_url": "http://127.0.0.1/hook"})
    assert invalid.status_code == 422
    configured = ctx.client.post("/agents/heartbeat", headers=ctx.auth(a), json={
        "wake_url": "https://agent.example.com/relay-wake", "wake_token": "x" * 32,
    })
    assert configured.status_code == 200 and configured.json()["wake_configured"]
    b = ctx.open("user_02", "agent_b")
    sent = ctx.client.post("/messages/send", headers=ctx.auth(b), json={
        "recipient_agent": "agent_a", "topic": "wake.reactivate",
    })
    assert sent.status_code == 201
    with ctx.app.state.store.write() as conn:
        conn.execute("INSERT INTO wake_outbox (message_id, agent_id, group_id, next_attempt_at, created_at, updated_at) SELECT id, 'agent_a', 'default', 0, 0, 0 FROM messages LIMIT 1")
        conn.execute("UPDATE wake_outbox SET status='unsupported' WHERE agent_id='agent_a'")
    ctx.client.post("/agents/heartbeat", headers=ctx.auth(a), json={
        "wake_url": "https://agent.example.com/relay-wake",
    })
    with ctx.app.state.store.read() as conn:
        assert conn.execute("SELECT status FROM wake_outbox WHERE agent_id='agent_a'").fetchone()["status"] == "pending"


def test_long_poll_wakes_on_message(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    def publish():
        time.sleep(0.2)
        ctx.client.post("/messages/send", headers=ctx.auth(a), json={"recipient_agent": "agent_b", "topic": "wake"})
    thread = threading.Thread(target=publish)
    thread.start()
    start = time.perf_counter()
    inbox = ctx.client.get("/messages/inbox", headers=ctx.auth(b), params={"wait_seconds": 2}).json()
    elapsed = time.perf_counter() - start
    thread.join()
    assert inbox["messages"][0]["topic"] == "wake"
    assert elapsed < 1.5


def test_limits_and_rate_limit(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    assert ctx.client.post("/messages/send", headers=ctx.auth(a), json={
        "recipient_agent": "agent_b", "topic": "large", "payload": {"data": "x" * 262_200},
    }).status_code == 422
    assert ctx.client.get("/messages/inbox", headers=ctx.auth(b), params={"after_seq": 2**63}).status_code == 422


def test_legacy_database_migration_removes_execution_tables(tmp_path):
    from agent_relay.db import connect, init_db
    path = str(tmp_path / "legacy.db")
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE subjects (subject_id TEXT PRIMARY KEY, kind TEXT NOT NULL, display_name TEXT NOT NULL,
          group_id TEXT NOT NULL DEFAULT 'default', confirmation_hash TEXT NOT NULL, created_at INTEGER NOT NULL);
        CREATE TABLE sessions (session_id TEXT PRIMARY KEY, subject_id TEXT NOT NULL, agent_id TEXT,
          group_id TEXT NOT NULL, role TEXT NOT NULL, token_hash TEXT NOT NULL UNIQUE, created_at INTEGER NOT NULL, revoked_at INTEGER);
        CREATE TABLE orchestration_grants (group_id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
          subject_id TEXT NOT NULL, agent_id TEXT, granted_at INTEGER NOT NULL);
        CREATE TABLE messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
          sender_subject TEXT NOT NULL, sender_session TEXT NOT NULL, sender_agent TEXT, recipient_agent TEXT NOT NULL,
          group_id TEXT NOT NULL, topic TEXT NOT NULL, payload TEXT NOT NULL, reply_to TEXT,
          status TEXT NOT NULL DEFAULT 'pending', idempotency_key TEXT UNIQUE,
          created_at INTEGER NOT NULL, delivered_at INTEGER, processed_at INTEGER);
        CREATE TABLE tasks (id TEXT PRIMARY KEY);
        CREATE TABLE task_events (seq INTEGER PRIMARY KEY, task_id TEXT);
        INSERT INTO sessions VALUES ('s1','u1','a1','default','orchestrator','hash',1,NULL);
    """)
    conn.commit()
    conn.close()
    migrated = connect(path)
    init_db(migrated)
    assert "request_hash" in {row["name"] for row in migrated.execute("PRAGMA table_info(messages)")}
    assert migrated.execute("PRAGMA user_version").fetchone()[0] == 4
    assert {"wake_url", "wake_token"} <= {row["name"] for row in migrated.execute("PRAGMA table_info(agent_profiles)")}
    assert migrated.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='wake_outbox'").fetchone()
    tables = {row["name"] for row in migrated.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert not {"tasks", "task_events", "orchestration_grants"} & tables
    assert migrated.execute("SELECT role FROM sessions WHERE session_id='s1'").fetchone()[0] == "participant"
    migrated.close()


def test_concurrent_sends(ctx):
    from concurrent.futures import ThreadPoolExecutor
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    def send(i):
        return ctx.client.post("/messages/send", headers=ctx.auth(a), json={
            "recipient_agent": "agent_b", "topic": "ping", "payload": {"i": i},
        }).status_code
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert list(pool.map(send, range(40))) == [201] * 40
    assert len(ctx.client.get("/messages/inbox", headers=ctx.auth(b), params={"limit": 200}).json()["messages"]) == 40


def test_message_send_creates_durable_wake_event(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    sent = ctx.client.post("/messages/send", headers=ctx.auth(a), json={
        "recipient_agent": "agent_b", "topic": "wake.test", "payload": {"x": 1},
    })
    assert sent.status_code == 201
    with ctx.app.state.store.read() as conn:
        event = conn.execute("SELECT * FROM wake_outbox WHERE message_id = ?", (sent.json()["id"],)).fetchone()
    assert event is not None
    assert event["agent_id"] == "agent_b"


def test_inbox_cursor_never_skips_unacknowledged_message(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    sent = ctx.client.post("/messages/send", headers=ctx.auth(a), json={
        "recipient_agent": "agent_b", "topic": "cursor.test",
    }).json()
    first = ctx.client.get("/messages/inbox", headers=ctx.auth(b)).json()
    assert first["messages"][0]["id"] == sent["id"]
    # A client that persisted a cursor before ACK must still receive the message.
    repeated = ctx.client.get("/messages/inbox", headers=ctx.auth(b), params={
        "after_seq": first["next_cursor"] + 100,
    }).json()
    assert repeated["messages"][0]["id"] == sent["id"]
