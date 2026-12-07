"""Run after `agent-relay serve`: python examples/two_agents.py"""

from agent_relay.client import RelayClient

admin = RelayClient(admin_token="replace-with-your-admin-token")
# Register subjects once. Store the returned confirmation secrets in your secret manager.
owner = admin.create_subject("owner", "human", "Owner")
researcher = admin.create_subject("researcher", "agent", "Researcher")
writer = admin.create_subject("writer", "agent", "Writer")

window_a = admin.open_session(
    "owner", owner["confirmation"], "researcher", researcher["confirmation"],
)
window_b = admin.open_session(
    "owner", owner["confirmation"], "writer", writer["confirmation"],
)

admin.claim_orchestrator(window_a["session_token"])
message = admin.send(
    window_a["session_token"],
    "writer",
    "draft.request",
    {"brief": "Write a short introduction"},
    idempotency_key="brief-001",
)
print("Sent:", message["id"])

inbox = admin.inbox(window_b["session_token"])
for item in inbox["messages"]:
    print("Received:", item["topic"], item["payload"])
    admin.ack(window_b["session_token"], item["id"])
