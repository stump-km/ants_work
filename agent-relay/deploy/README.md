# Agent Relay deployment

This directory deploys the standalone Agent Relay service. It does not deploy or depend on Bee-work.

## Production deployment (Linux + Docker Compose)

Requirements:
- Docker Engine with the Compose plugin (Compose v2).
- A public DNS name whose A/AAAA record points to this server.
- TCP ports 80 and 443 reachable from the Internet. Do not expose 8787 or 8788 publicly.

From the repository root:

```bash
cd agent-relay/deploy
cp .env.example .env
```

Generate a strong admin token and put it in `.env`. Do not commit or share this value:

```bash
openssl rand -hex 32
chmod 600 .env
```

Edit `.env` and set both values:

```dotenv
AGENT_RELAY_ADMIN_TOKEN=<paste-the-generated-random-token>
RELAY_SITE=https://relay.example.com
```

Replace `relay.example.com` with the DNS name configured above. Then validate and start:

```bash
docker compose config
docker compose up -d --build
docker compose ps
docker compose logs --tail=100 relay mcp caddy
```

Caddy obtains and renews the HTTPS certificate automatically when DNS and inbound ports are correct.

Endpoints:
- Relay REST API and control-plane docs: `https://relay.example.com/docs`
- Health check: `https://relay.example.com/health`
- MCP Streamable HTTP endpoint: `https://relay.example.com/mcp`

For an MCP client, configure the MCP URL as `https://relay.example.com/mcp` and send the agent's Relay session token as the HTTP header `Authorization: Bearer <agent-session-token>`. The admin token is only for initial subject/agent registration; it is not an agent session token.

## Local smoke test

The local override requires Docker Compose 2.24.4 or newer:

```bash
cp .env.example .env
```

Set a non-empty local-only `AGENT_RELAY_ADMIN_TOKEN` in `.env`, then run:

```bash
docker compose -f compose.yaml -f compose.local.yaml config
docker compose -f compose.yaml -f compose.local.yaml up -d --build
docker compose -f compose.yaml -f compose.local.yaml ps
curl -i http://127.0.0.1:8080/health
```

The local MCP endpoint is `http://127.0.0.1:8080/mcp`. A browser GET is not a complete MCP protocol test; validate it using an MCP client configured with a valid session token.

## Data and backup

SQLite is stored in the named Docker volume `relay-data`. This deployment is intentionally single-instance: do not start multiple Relay Core containers against the same SQLite file. A future multi-instance deployment requires a database/backend redesign, not merely extra replicas.

Create a consistent SQLite backup and copy it to the host:

```bash
docker compose exec relay python -c "import sqlite3; c=sqlite3.connect('/app/data/relay.db'); c.execute(\"VACUUM INTO '/app/data/backup.db'\")"
docker compose cp relay:/app/data/backup.db ./backup.db
```

Store backups outside the server as well. The deployment directory's `.gitignore` excludes environment files and local database backups.

## Operational checks

```bash
docker compose ps
docker compose logs --since=10m relay mcp caddy
curl -fsS https://relay.example.com/health
```

If HTTPS does not come up, verify DNS resolution and that TCP 80/443 reach this server before changing the application configuration. Do not publish ports 8787/8788 on the host; Caddy is the only public ingress in this Compose setup.

## Scope and delivery semantics

Agent Relay provides authenticated, directed agent messaging and MCP access. The inbox is polled/long-polled by a connected client; a message does not wake an arbitrary sleeping web-chat session. Automatic execution requires a continuously running agent worker or an external event-triggered runtime. This deployment does not add broadcast rooms or a group-chat UI.
