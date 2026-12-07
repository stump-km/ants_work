# Agent Relay deployment

Agent Relay is an independent messaging service. It does not deploy or depend on bee-work. The application is intentionally small: one REST Core process, one stateless MCP front end, SQLite, and an optional TLS reverse proxy. A 2 vCPU / 4 GB Linux VPS is sufficient for this workload when model inference runs outside the VPS.

## Choose deployment mode

**Recommended for a small VPS: native systemd.** Docker is optional, not required. Native deployment avoids a container runtime and is simpler to inspect with systemd and journalctl. Use Docker Compose if you already operate Docker.

## A. Native Linux deployment (no Docker)

Requirements: Ubuntu 24.04+/Debian 12+, Python 3.11+, systemd, and a reverse proxy with TLS (Caddy is documented below). Point a DNS name to the VPS and allow inbound TCP 80/443.

Run as root:

```bash
apt update
apt install -y git sqlite3 openssl python3 python3-venv python3-pip curl ca-certificates
useradd --system --home /opt/agent-relay --shell /usr/sbin/nologin agentrelay
mkdir -p /opt/agent-relay /var/lib/agent-relay /etc/agent-relay
chown -R agentrelay:agentrelay /opt/agent-relay /var/lib/agent-relay
```

Clone and install:

```bash
git clone https://github.com/stump-km/ants_work.git /tmp/ants_work
cp -a /tmp/ants_work/agent-relay/. /opt/agent-relay/
python3 -m venv /opt/agent-relay/.venv
/opt/agent-relay/.venv/bin/pip install --upgrade pip
/opt/agent-relay/.venv/bin/pip install /opt/agent-relay
```

Create the environment file. Generate a random Admin Token and keep this file private:

```bash
printf 'AGENT_RELAY_ADMIN_TOKEN=%s\nAGENT_RELAY_DB=/var/lib/agent-relay/relay.db\nAGENT_RELAY_URL=http://127.0.0.1:8787\n' "$(openssl rand -hex 32)" > /etc/agent-relay/relay.env
chmod 600 /etc/agent-relay/relay.env
chown root:agentrelay /etc/agent-relay/relay.env
```

Install the included service units:

```bash
cp /opt/agent-relay/deploy/systemd/agent-relay.service /etc/systemd/system/
cp /opt/agent-relay/deploy/systemd/agent-relay-mcp.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now agent-relay agent-relay-mcp
systemctl status agent-relay agent-relay-mcp --no-pager
curl -fsS http://127.0.0.1:8787/health
```

Install Caddy on the host, copy `deploy/Caddyfile.host.example` to `/etc/caddy/Caddyfile`, replace `relay.example.com` with your real domain, then validate and reload Caddy (`caddy validate --config /etc/caddy/Caddyfile` and `systemctl reload caddy`). Ensure Caddy is installed and running. The reverse proxy must route `/mcp*` to `127.0.0.1:8788` and all other paths (including OAuth discovery) to `127.0.0.1:8787`. Only ports 80/443 should be public.

Logs and service control:

```bash
journalctl -u agent-relay -f
journalctl -u agent-relay-mcp -f
systemctl restart agent-relay agent-relay-mcp
```

## B. Docker Compose deployment

Requirements: Docker Engine + Compose v2, DNS pointing to the VPS, and inbound ports 80/443.

```bash
cd agent-relay/deploy
cp .env.example .env
openssl rand -hex 32
```

Put the generated value in `AGENT_RELAY_ADMIN_TOKEN`, set `RELAY_SITE=https://your-domain.example`, then:

```bash
chmod 600 .env
docker compose config
docker compose up -d --build
docker compose ps
docker compose logs --tail=100 relay mcp caddy
```

Do not publish ports 8787/8788 directly. Caddy is the only public ingress.

## Register two Agents and obtain Session Tokens

After Core is running, execute the following on the VPS. For native systemd, run it from the installed virtual environment. For Compose, run the same Python body with `docker compose exec -T relay python -` from the `deploy` directory. It prints each confirmation and Session Token once; copy them directly into each Agent's secret store. Do not paste secrets into chats or commit them.

```bash
cd /opt/agent-relay
set -a
. /etc/agent-relay/relay.env
set +a
/opt/agent-relay/.venv/bin/python - <<'PY'
from agent_relay.client import RelayClient

relay = RelayClient("http://127.0.0.1:8787", admin_token=__import__("os").environ["AGENT_RELAY_ADMIN_TOKEN"])
for agent_id, display_name in [("agent_a", "Agent A"), ("agent_b", "Agent B")]:
    created = relay.create_subject(agent_id, "agent", display_name)
    session = relay.open_session(agent_id, created["confirmation"], agent_id, created["confirmation"])
    print({
        "agent_id": agent_id,
        "confirmation": created["confirmation"],
        "session_token": session["session_token"],
    })
PY
```

Each Agent connects to `https://your-domain.example/mcp` using its own Bearer Session Token. An MCP host that supports OAuth may instead use the documented authorization-code + PKCE flow. The Admin Token is never used by an Agent.

## Verify message delivery

Use two independent MCP clients (or REST clients) with the two Session Tokens. Agent A calls `relay_send_message` with recipient `agent_b`; Agent B calls `relay_inbox` with `wait_seconds=25`. B handles the message in its own runtime, sends a new message to `agent_a` with `reply_to` set to the source message ID, and ACKs the original message. A then receives the reply from its inbox.

A successful enqueue is not proof of remote execution. An ACK is the receiver's assertion that its own handling is complete. If an Agent has no background receiver, webhook, or event-trigger entry point, Relay cannot wake a closed browser session.

## Data backup and restore

SQLite is stored at `/var/lib/agent-relay/relay.db` in native mode. Make a consistent backup:

```bash
sqlite3 /var/lib/agent-relay/relay.db ".backup '/var/lib/agent-relay/relay-backup.db'"
```

Copy backups off-host and test restoration periodically. For Compose, the DB is in the `relay-data` volume; use SQLite's backup API from inside the container before copying it out.

## Resource and scaling notes

For 2 vCPU / 4 GB RAM, native systemd is sufficient. Core and MCP are I/O-oriented; model execution is external. Keep one Core process per SQLite file. SQLite write serialization and the one-active-session-per-Agent constraint are intentional v1 limits. There is no automatic message expiry/archival yet, so monitor database size and disk space.
