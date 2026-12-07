from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from agent_relay.app import create_app


@pytest.fixture()
def ctx(tmp_path):
    app = create_app(str(tmp_path / "relay.db"), "test-admin")
    with TestClient(app) as client:
        relay = ClientContext(client)
        relay.app = app
        relay.register("user_01", "human")
        relay.register("user_02", "human")
        relay.register("agent_a", "agent")
        relay.register("agent_b", "agent")
        yield relay


class ClientContext:
    def __init__(self, client: TestClient):
        self.client = client
        self.admin = {"X-Admin-Token": "test-admin"}
        self.confirmations: dict[str, str] = {}

    def register(self, subject_id: str, kind: str):
        response = self.client.post(
            "/subjects",
            headers=self.admin,
            json={"subject_id": subject_id, "kind": kind, "display_name": subject_id},
        )
        assert response.status_code == 201, response.text
        self.confirmations[subject_id] = response.json()["confirmation"]

    def open(self, subject_id="user_01", agent_id="agent_a"):
        response = self.client.post(
            "/sessions/open",
            json={
                "subject_id": subject_id,
                "confirmation": self.confirmations[subject_id],
                "agent_id": agent_id,
                "agent_confirmation": self.confirmations[agent_id] if agent_id else None,
            },
        )
        assert response.status_code == 201, response.text
        return response.json()

    @staticmethod
    def auth(session):
        return {"Authorization": f"Bearer {session['session_token']}"}


def test_health(ctx):
    assert ctx.client.get("/health").json() == {
        "ok": True, "service": "agent-relay", "version": "0.4.0"
    }


def test_subject_confirmation_and_session_auth(ctx):
    bad = ctx.client.post(
        "/sessions/open",
        json={"subject_id": "user_01", "confirmation": "wrong", "agent_id": "agent_a"},
    )
    assert bad.status_code == 401
    session = ctx.open()
    assert ctx.client.get(f"/sessions/{session['session_id']}").status_code == 401
    assert ctx.client.get(
        f"/sessions/{session['session_id']}", headers=ctx.auth(session)
    ).json()["subject_id"] == "user_01"


def test_message_round_trip_and_ack(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    sent = ctx.client.post(
        "/messages/send",
        headers=ctx.auth(a),
        json={"recipient_agent": "agent_b", "topic": "ping", "payload": {"value": 1}},
    )
    assert sent.status_code == 201, sent.text
    message_id = sent.json()["id"]
    inbox = ctx.client.get("/messages/inbox", headers=ctx.auth(b)).json()
    assert inbox["messages"][0]["id"] == message_id
    assert inbox["messages"][0]["status"] == "delivered"
    assert ctx.client.post("/messages/ack", headers=ctx.auth(b), json={"message_id": message_id}).status_code == 200
    assert ctx.client.get("/messages/inbox", headers=ctx.auth(b)).json()["messages"] == []


def test_idempotent_send(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    body = {"recipient_agent": "agent_b", "topic": "ping", "idempotency_key": "once"}
    first = ctx.client.post("/messages/send", headers=ctx.auth(a), json=body)
    second = ctx.client.post("/messages/send", headers=ctx.auth(a), json=body)
    assert first.json()["id"] == second.json()["id"]
    inbox = ctx.client.get("/messages/inbox", headers=ctx.auth(b)).json()
    assert len(inbox["messages"]) == 1


def test_subject_switch_revokes_old_token_and_grant(ctx):
    a = ctx.open()
    assert ctx.client.post("/orchestrator/claim", headers=ctx.auth(a)).status_code == 201
    switched = ctx.client.post(
        f"/sessions/{a['session_id']}/subject",
        headers=ctx.auth(a),
        json={
            "subject_id": "user_02", "confirmation": ctx.confirmations["user_02"],
            "agent_confirmation": ctx.confirmations["agent_a"],
        },
    )
    assert switched.status_code == 200, switched.text
    assert switched.json()["role"] == "participant"
    assert ctx.client.get("/agents", headers=ctx.auth(a)).status_code == 401
    assert ctx.client.get("/agents", headers=ctx.auth(switched.json())).status_code == 200
    assert ctx.client.get("/orchestrator", headers=ctx.auth(switched.json())).json()["orchestrator"] is None


def test_orchestrator_is_exclusive_and_transferable(ctx):
    a, b = ctx.open("user_01", "agent_a"), ctx.open("user_01", "agent_b")
    assert ctx.client.post("/orchestrator/claim", headers=ctx.auth(a)).status_code == 201
    assert ctx.client.post("/orchestrator/claim", headers=ctx.auth(b)).status_code == 409
    transfer = ctx.client.post(
        "/orchestrator/transfer", headers=ctx.auth(a), json={"to_session_id": b["session_id"]}
    )
    assert transfer.status_code == 200, transfer.text
    assert ctx.client.get("/orchestrator", headers=ctx.auth(a)).json()["orchestrator"]["session_id"] == b["session_id"]
    assert ctx.client.post("/orchestrator/release", headers=ctx.auth(a)).status_code == 403
    assert ctx.client.post("/orchestrator/release", headers=ctx.auth(b)).status_code == 200


def test_role_cannot_escalate_through_ui_endpoint(ctx):
    a = ctx.open()
    response = ctx.client.post(
        f"/sessions/{a['session_id']}/role", headers=ctx.auth(a), json={"role": "orchestrator"}
    )
    assert response.status_code == 422


def test_unknown_recipient_is_rejected(ctx):
    a = ctx.open()
    response = ctx.client.post(
        "/messages/send", headers=ctx.auth(a),
        json={"recipient_agent": "missing", "topic": "ping"},
    )
    assert response.status_code == 404


def test_admin_token_is_required(ctx):
    response = ctx.client.post(
        "/subjects", json={"subject_id": "x", "kind": "agent", "display_name": "X"}
    )
    assert response.status_code == 401


def test_agent_binding_requires_agent_confirmation(ctx):
    response = ctx.client.post('/sessions/open', json={
        'subject_id': 'user_01', 'confirmation': ctx.confirmations['user_01'], 'agent_id': 'agent_a',
    })
    assert response.status_code == 401
    response = ctx.client.post('/sessions/open', json={
        'subject_id': 'user_01', 'confirmation': ctx.confirmations['user_01'],
        'agent_id': 'agent_a', 'agent_confirmation': 'wrong',
    })
    assert response.status_code == 401


def test_one_active_session_per_agent_and_revoke(ctx):
    first = ctx.open()
    duplicate = ctx.client.post('/sessions/open', json={
        'subject_id': 'user_01', 'confirmation': ctx.confirmations['user_01'],
        'agent_id': 'agent_a', 'agent_confirmation': ctx.confirmations['agent_a'],
    })
    assert duplicate.status_code == 409
    assert ctx.client.post(f"/sessions/{first['session_id']}/revoke", headers=ctx.auth(first)).status_code == 200
    assert ctx.client.get('/agents', headers=ctx.auth(first)).status_code == 401
    second = ctx.open()
    assert second['session_id'] != first['session_id']


def test_subject_switch_requires_agent_confirmation_and_is_atomic(ctx):
    session = ctx.open()
    response = ctx.client.post(f"/sessions/{session['session_id']}/subject", headers=ctx.auth(session), json={
        'subject_id': 'user_02', 'confirmation': ctx.confirmations['user_02'],
    })
    assert response.status_code == 401
    assert ctx.client.get('/agents', headers=ctx.auth(session)).status_code == 200


def test_idempotency_key_rejects_different_payload(ctx):
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    body = {'recipient_agent': 'agent_b', 'topic': 'ping', 'payload': {'v': 1}, 'idempotency_key': 'same'}
    assert ctx.client.post('/messages/send', headers=ctx.auth(a), json=body).status_code == 201
    body['payload'] = {'v': 2}
    assert ctx.client.post('/messages/send', headers=ctx.auth(a), json=body).status_code == 409
    assert len(ctx.client.get('/messages/inbox', headers=ctx.auth(b)).json()['messages']) == 1


def test_reply_must_belong_to_conversation(ctx):
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    message = ctx.client.post('/messages/send', headers=ctx.auth(a), json={
        'recipient_agent': 'agent_b', 'topic': 'ping',
    }).json()
    ctx.client.post('/messages/send', headers=ctx.auth(b), json={
        'recipient_agent': 'agent_a', 'topic': 'pong', 'reply_to': message['id'],
    })
    response = ctx.client.post('/messages/send', headers=ctx.auth(a), json={
        'recipient_agent': 'agent_b', 'topic': 'invalid', 'reply_to': message['id'],
    })
    assert response.status_code == 400


def test_batch_send_is_atomic(ctx):
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    response = ctx.client.post('/messages/send_batch', headers=ctx.auth(a), json={'messages': [
        {'recipient_agent': 'agent_b', 'topic': 'ok'},
        {'recipient_agent': 'missing', 'topic': 'bad'},
    ]})
    assert response.status_code == 404
    assert ctx.client.get('/messages/inbox', headers=ctx.auth(b)).json()['messages'] == []


def test_batch_ack_rejects_foreign_message_atomically(ctx):
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    messages = ctx.client.post('/messages/send_batch', headers=ctx.auth(a), json={'messages': [
        {'recipient_agent': 'agent_b', 'topic': 'one'},
        {'recipient_agent': 'agent_b', 'topic': 'two'},
    ]}).json()['messages']
    response = ctx.client.post('/messages/ack_batch', headers=ctx.auth(b), json={
        'message_ids': [messages[0]['id'], 'msg_missing'],
    })
    assert response.status_code == 404
    assert len(ctx.client.get('/messages/inbox', headers=ctx.auth(b)).json()['messages']) == 2
    assert ctx.client.post('/messages/ack_batch', headers=ctx.auth(b), json={
        'message_ids': [messages[0]['id'], messages[1]['id']],
    }).json() == {'processed': 2}


def test_payload_and_cursor_limits(ctx):
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    assert ctx.client.post('/messages/send', headers=ctx.auth(a), json={
        'recipient_agent': 'agent_b', 'topic': 'large', 'payload': {'data': 'x' * 262_200},
    }).status_code == 422
    assert ctx.client.get('/messages/inbox', headers=ctx.auth(b), params={'after_seq': 2**63}).status_code == 422


def test_confirmation_rate_limit(tmp_path):
    app = create_app(str(tmp_path / 'relay.db'), 'test-admin', confirm_failures=2)
    with TestClient(app) as client:
        client.post('/subjects', headers={'X-Admin-Token': 'test-admin'}, json={
            'subject_id': 'user', 'kind': 'human', 'display_name': 'User',
        })
        statuses = [client.post('/sessions/open', json={
            'subject_id': 'user', 'confirmation': 'wrong',
        }).status_code for _ in range(3)]
        assert statuses == [401, 401, 429]


def test_request_body_limit(tmp_path):
    app = create_app(str(tmp_path / 'relay.db'), 'test-admin', max_body_bytes=32)
    with TestClient(app) as client:
        response = client.post('/subjects', headers={'X-Admin-Token': 'test-admin'}, content=b'x' * 33)
        assert response.status_code == 413


def test_group_isolation(ctx):
    ctx.register('other_agent', 'agent')
    # Re-register in another group under a unique id.
    response = ctx.client.post('/subjects', headers=ctx.admin, json={
        'subject_id': 'foreign_agent', 'kind': 'agent', 'display_name': 'Foreign', 'group_id': 'other',
    })
    assert response.status_code == 201
    foreign_confirmation = response.json()['confirmation']
    foreign = ctx.client.post('/sessions/open', json={
        'subject_id': 'foreign_agent', 'confirmation': foreign_confirmation,
        'agent_id': 'foreign_agent', 'group_id': 'other',
    }).json()
    local = ctx.open('user_01', 'agent_a')
    assert ctx.client.post('/messages/send', headers=ctx.auth(local), json={
        'recipient_agent': 'foreign_agent', 'topic': 'ping',
    }).status_code == 404
    assert ctx.client.get('/orchestrator', headers=ctx.auth(foreign), params={'group_id': 'default'}).status_code == 403


def test_concurrent_sends(ctx):
    from concurrent.futures import ThreadPoolExecutor
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    def send(i):
        return ctx.client.post('/messages/send', headers=ctx.auth(a), json={
            'recipient_agent': 'agent_b', 'topic': 'ping', 'payload': {'i': i},
        }).status_code
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert list(pool.map(send, range(40))) == [201] * 40
    inbox = ctx.client.get('/messages/inbox', headers=ctx.auth(b), params={'limit': 200}).json()
    assert len(inbox['messages']) == 40


def test_legacy_database_migration(tmp_path):
    import sqlite3

    from agent_relay.db import connect, init_db
    path = str(tmp_path / 'legacy.db')
    conn = sqlite3.connect(path)
    conn.executescript('''
        CREATE TABLE subjects (subject_id TEXT PRIMARY KEY, kind TEXT NOT NULL, display_name TEXT NOT NULL,
          group_id TEXT NOT NULL DEFAULT 'default', confirmation_hash TEXT NOT NULL, created_at INTEGER NOT NULL);
        CREATE TABLE sessions (session_id TEXT PRIMARY KEY, subject_id TEXT NOT NULL, agent_id TEXT,
          group_id TEXT NOT NULL, role TEXT NOT NULL, token_hash TEXT NOT NULL UNIQUE, created_at INTEGER NOT NULL, revoked_at INTEGER);
        CREATE TABLE orchestration_grants (group_id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
          subject_id TEXT NOT NULL, agent_id TEXT, granted_at INTEGER NOT NULL);
        CREATE TABLE messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
          sender_subject TEXT NOT NULL, sender_session TEXT NOT NULL, sender_agent TEXT, recipient_agent TEXT NOT NULL,
          group_id TEXT NOT NULL, topic TEXT NOT NULL, payload TEXT NOT NULL, reply_to TEXT, status TEXT NOT NULL DEFAULT 'pending',
          idempotency_key TEXT UNIQUE, created_at INTEGER NOT NULL, delivered_at INTEGER, processed_at INTEGER);
    ''')
    conn.commit(); conn.close()
    migrated = connect(path)
    init_db(migrated)
    columns = {row['name'] for row in migrated.execute('PRAGMA table_info(messages)')}
    assert 'request_hash' in columns
    assert migrated.execute('PRAGMA user_version').fetchone()[0] == 2
    migrated.close()


def test_task_lifecycle_and_result_message(ctx):
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    published = ctx.client.post('/tasks', headers=ctx.auth(a), json={
        'recipient_agent': 'agent_b', 'topic': 'work.request', 'payload': {'value': 7},
        'timeout_seconds': 30, 'max_attempts': 2,
    })
    assert published.status_code == 201, published.text
    task_id = published.json()['id']
    claimed = ctx.client.get('/tasks/wait', headers=ctx.auth(b)).json()['task']
    assert claimed['id'] == task_id and claimed['state'] == 'running' and claimed['attempt'] == 1
    completed = ctx.client.post(f'/tasks/{task_id}/complete', headers=ctx.auth(b), json={
        'lease_id': claimed['lease_id'], 'result': {'answer': 42},
    })
    assert completed.status_code == 200, completed.text
    assert completed.json()['state'] == 'succeeded'
    detail = ctx.client.get(f'/tasks/{task_id}', headers=ctx.auth(a)).json()
    assert detail['result'] == {'answer': 42}
    assert [event['kind'] for event in detail['events']] == ['published', 'claimed', 'completed']
    inbox = ctx.client.get('/messages/inbox', headers=ctx.auth(a)).json()
    assert inbox['messages'][0]['topic'] == 'task.completed'
    assert inbox['messages'][0]['payload']['result'] == {'answer': 42}


def test_task_retry_budget(ctx):
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    task_id = ctx.client.post('/tasks', headers=ctx.auth(a), json={
        'recipient_agent': 'agent_b', 'topic': 'work', 'max_attempts': 2,
    }).json()['id']
    first = ctx.client.get('/tasks/wait', headers=ctx.auth(b)).json()['task']
    failed = ctx.client.post(f'/tasks/{task_id}/fail', headers=ctx.auth(b), json={
        'lease_id': first['lease_id'], 'error': 'temporary',
    })
    assert failed.json()['state'] == 'queued'
    second = ctx.client.get('/tasks/wait', headers=ctx.auth(b)).json()['task']
    assert second['attempt'] == 2
    failed = ctx.client.post(f'/tasks/{task_id}/fail', headers=ctx.auth(b), json={
        'lease_id': second['lease_id'], 'error': 'permanent',
    })
    assert failed.json()['state'] == 'failed'


def test_expired_lease_rejects_late_result_and_retries(ctx):
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    task_id = ctx.client.post('/tasks', headers=ctx.auth(a), json={
        'recipient_agent': 'agent_b', 'topic': 'work', 'timeout_seconds': 5, 'max_attempts': 2,
    }).json()['id']
    first = ctx.client.get('/tasks/wait', headers=ctx.auth(b)).json()['task']
    with ctx.app.state.store.write() as conn:
        conn.execute('UPDATE tasks SET lease_expires = 1 WHERE id = ?', (task_id,))
    late = ctx.client.post(f'/tasks/{task_id}/complete', headers=ctx.auth(b), json={
        'lease_id': first['lease_id'], 'result': {'late': True},
    })
    assert late.status_code == 409
    second = ctx.client.get('/tasks/wait', headers=ctx.auth(b)).json()['task']
    assert second['attempt'] == 2
    with ctx.app.state.store.write() as conn:
        conn.execute('UPDATE tasks SET lease_expires = 1 WHERE id = ?', (task_id,))
    assert ctx.client.get('/tasks/wait', headers=ctx.auth(b)).json()['task'] is None
    detail = ctx.client.get(f'/tasks/{task_id}', headers=ctx.auth(a)).json()
    assert detail['state'] == 'failed' and detail['error'] == 'lease expired'
    assert ctx.client.get('/messages/inbox', headers=ctx.auth(a)).json()['messages'][0]['topic'] == 'task.failed'


def test_task_cancel_permissions(ctx):
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('agent_b', 'agent_b')
    task_id = ctx.client.post('/tasks', headers=ctx.auth(a), json={
        'recipient_agent': 'agent_b', 'topic': 'work',
    }).json()['id']
    assert ctx.client.post(f'/tasks/{task_id}/cancel', headers=ctx.auth(b)).status_code == 403
    assert ctx.client.post(f'/tasks/{task_id}/cancel', headers=ctx.auth(a)).status_code == 200


def test_agent_heartbeat_and_online_status(ctx):
    a = ctx.open('user_01', 'agent_a')
    assert ctx.client.post('/agents/heartbeat', headers=ctx.auth(a), json={
        'adapter': 'mock', 'capabilities': ['echo'],
    }).status_code == 200
    agents = ctx.client.get('/agents', headers=ctx.auth(a)).json()['agents']
    agent_a = next(item for item in agents if item['agent_id'] == 'agent_a')
    assert agent_a['online'] and agent_a['adapter'] == 'mock' and agent_a['capabilities'] == ['echo']


def test_inbox_long_poll_wakes_on_send(ctx):
    import threading
    import time
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    def publish():
        time.sleep(0.2)
        ctx.client.post('/messages/send', headers=ctx.auth(a), json={
            'recipient_agent': 'agent_b', 'topic': 'wake',
        })
    thread = threading.Thread(target=publish)
    thread.start()
    start = time.perf_counter()
    inbox = ctx.client.get('/messages/inbox', headers=ctx.auth(b), params={'wait_seconds': 2}).json()
    elapsed = time.perf_counter() - start
    thread.join()
    assert inbox['messages'][0]['topic'] == 'wake'
    assert elapsed < 1.5


def test_task_idempotency_conflict(ctx):
    a, _b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    body = {'recipient_agent': 'agent_b', 'topic': 'work', 'payload': {'v': 1}, 'idempotency_key': 'task-once'}
    first = ctx.client.post('/tasks', headers=ctx.auth(a), json=body)
    second = ctx.client.post('/tasks', headers=ctx.auth(a), json=body)
    assert first.json()['id'] == second.json()['id']
    body['payload'] = {'v': 2}
    assert ctx.client.post('/tasks', headers=ctx.auth(a), json=body).status_code == 409
    body['payload'] = {'v': 1}
    body['timeout_seconds'] = 30
    assert ctx.client.post('/tasks', headers=ctx.auth(a), json=body).status_code == 409


def test_background_reaper_recovers_abandoned_task(ctx):
    import time
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    task_id = ctx.client.post('/tasks', headers=ctx.auth(a), json={
        'recipient_agent': 'agent_b', 'topic': 'work', 'timeout_seconds': 5, 'max_attempts': 1,
    }).json()['id']
    ctx.client.get('/tasks/wait', headers=ctx.auth(b))
    with ctx.app.state.store.write() as conn:
        conn.execute('UPDATE tasks SET lease_expires = 1 WHERE id = ?', (task_id,))
    time.sleep(1.3)
    assert ctx.client.get(f'/tasks/{task_id}', headers=ctx.auth(a)).json()['state'] == 'failed'


def test_task_heartbeat_extends_lease(ctx):
    a, b = ctx.open('user_01', 'agent_a'), ctx.open('user_01', 'agent_b')
    task_id = ctx.client.post('/tasks', headers=ctx.auth(a), json={
        'recipient_agent': 'agent_b', 'topic': 'work', 'timeout_seconds': 5,
    }).json()['id']
    task = ctx.client.get('/tasks/wait', headers=ctx.auth(b)).json()['task']
    renewed = ctx.client.post(f'/tasks/{task_id}/heartbeat', headers=ctx.auth(b), json={'lease_id': task['lease_id']})
    assert renewed.status_code == 200
    assert renewed.json()['lease_expires'] >= task['lease_expires']
    with ctx.app.state.store.write() as conn:
        conn.execute('UPDATE tasks SET lease_expires = 1 WHERE id = ?', (task_id,))
    assert ctx.client.post(f'/tasks/{task_id}/heartbeat', headers=ctx.auth(b), json={'lease_id': task['lease_id']}).status_code == 409
