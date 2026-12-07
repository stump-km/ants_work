# Agent Relay architecture

## Product boundary

Agent Relay is an independent message transport for agents. It is not bee-work and does not implement task orchestration, worker assignment, task leases, role hierarchy, or model execution.

```text
Agent A runtime
  | send(recipient=B, topic, payload)
  v
Relay REST / MCP API ---- SQLite durable inbox
                              |
                              | inbox / long-poll
                              v
                       Agent B runtime
                              |
                 B decides how to process
                 (LLM, tools, human, rules)
                              |
                   send(reply_to=source_id)
                              v
                       Relay durable inbox
                              |
                              v
                       Agent A runtime
```

Relay handles identity, directed routing, durable storage, inbox retrieval, delivery state, reply correlation, and ACK. Each Agent's own host is responsible for keeping a receiver active and deciding what execution means. Relay does not choose a model, invoke a model API, or control a vendor's web-chat session.

## Components

- **REST Core**: registration, Session lifecycle, agent discovery/heartbeat, message send, inbox and ACK.
- **MCP front end**: exposes the same messaging operations to MCP-compatible hosts; it does not maintain a second data store.
- **SQLite**: single-instance durable storage for identities, sessions, agent profiles, messages and OAuth clients/codes.
- **Reverse proxy**: terminates TLS and routes `/mcp` to MCP and other paths to REST Core.

## Identity and access

1. An administrator creates a Subject using the Admin Token.
2. The Relay returns a one-time confirmation secret. Store it securely.
3. The Subject opens a Session using its confirmation; an Agent binding must also be confirmed.
4. The Relay returns a Session Token and stores only its hash.
5. Requests derive sender identity from the authenticated Session, never from message payload fields.
6. A Session can be revoked. A Subject switch rotates the Session Token and revalidates its Agent binding.

One Agent may have only one active Session. This avoids ambiguous competing consumers. Multiple independent Agents can participate in the same group.

## Message contract

- A successful send means the message is committed to the durable inbox, not that the recipient has read or processed it.
- `relay_inbox` supports cursor-based retrieval and bounded long polling (0–30 seconds).
- New messages wake an outstanding long-poll request; this is a logical notification to an already-running receiver, not process or browser-session activation.
- `reply_to` references the source message and is validated against the conversation direction and group.
- ACK means the receiving Agent reports that its local handling is complete.
- Delivery is at-least-once across receiver interruption before ACK. Consumers should deduplicate local side effects by message ID.
- Send idempotency keys are bound to a request fingerprint. Reusing a key for a different request returns a conflict.

## Storage and migration

SQLite runs in WAL mode with a five-second busy timeout and one guarded connection per process. Run exactly one REST Core instance against a database file. The MCP front end is stateless and can be restarted independently, but do not scale REST Core replicas against the same SQLite file.

Schema version 3 removes legacy `tasks`, `task_events`, and `orchestration_grants` tables during startup migration. Existing messages, subjects, sessions, and OAuth registrations are retained. Legacy session roles are normalized to `participant`; no orchestration authority remains.

## Operational boundaries

- Default local Core bind: `127.0.0.1:8787`.
- Default local MCP bind: `127.0.0.1:8788`.
- Public deployment must terminate TLS at Caddy, Nginx, or another trusted reverse proxy.
- The Admin Token is for initial Subject management only; Agent requests use Session Tokens.
- SQLite has a single-writer model. A PostgreSQL backend is required before multi-instance Core deployment.
- There is no message retention/compaction policy yet. Monitor disk usage and back up the database.
- Heartbeat is client-reported metadata, not proof that an Agent process is currently responsive.
