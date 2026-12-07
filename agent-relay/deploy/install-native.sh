#!/usr/bin/env bash
set -Eeuo pipefail

if [[ "${EUID}" -ne 0 ]]; then
  echo "Run this installer as root: sudo bash $0" >&2
  exit 1
fi

SOURCE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
APP_DIR="/opt/agent-relay"
DATA_DIR="/var/lib/agent-relay"
CONFIG_DIR="/etc/agent-relay"
ENV_FILE="${CONFIG_DIR}/relay.env"
SERVICE_DIR="/etc/systemd/system"

if ! command -v apt-get >/dev/null 2>&1; then
  echo "This installer supports Debian 12 / Ubuntu 24.04 or later." >&2
  exit 1
fi

apt-get update
DEBIAN_FRONTEND=noninteractive apt-get install -y \
  python3 python3-venv python3-pip curl ca-certificates openssl sqlite3

python3 - <<'PY'
import sys
if sys.version_info < (3, 11):
    raise SystemExit("Python 3.11 or later is required; found " + sys.version.split()[0])
PY

if ! id agentrelay >/dev/null 2>&1; then
  useradd --system --home "${APP_DIR}" --shell /usr/sbin/nologin agentrelay
fi

install -d -o root -g agentrelay -m 0750 "${APP_DIR}"
install -d -o agentrelay -g agentrelay -m 0750 "${DATA_DIR}"
install -d -o root -g root -m 0750 "${CONFIG_DIR}"

cp -a "${SOURCE_DIR}/." "${APP_DIR}/"
chown -R root:agentrelay "${APP_DIR}"

python3 -m venv "${APP_DIR}/.venv"
"${APP_DIR}/.venv/bin/pip" install --upgrade pip
"${APP_DIR}/.venv/bin/pip" install "${APP_DIR}"

if [[ ! -f "${ENV_FILE}" ]]; then
  umask 077
  printf 'AGENT_RELAY_ADMIN_TOKEN=%s\n' "$(openssl rand -hex 32)" > "${ENV_FILE}"
  printf 'AGENT_RELAY_DB=%s\n' "${DATA_DIR}/relay.db" >> "${ENV_FILE}"
  chown root:root "${ENV_FILE}"
  chmod 600 "${ENV_FILE}"
  echo "Created ${ENV_FILE} with a new Admin Token. Back it up securely."
else
  echo "Keeping existing ${ENV_FILE}; existing Admin Token will not be replaced."
fi

install -o root -g root -m 0644 "${APP_DIR}/deploy/systemd/agent-relay.service" "${SERVICE_DIR}/agent-relay.service"
install -o root -g root -m 0644 "${APP_DIR}/deploy/systemd/agent-relay-mcp.service" "${SERVICE_DIR}/agent-relay-mcp.service"

systemctl daemon-reload
systemctl enable agent-relay agent-relay-mcp
systemctl restart agent-relay
systemctl restart agent-relay-mcp

for attempt in $(seq 1 30); do
  if curl --fail --silent http://127.0.0.1:8787/health >/dev/null; then
    break
  fi
  if [[ "${attempt}" -eq 30 ]]; then
    systemctl status agent-relay --no-pager || true
    journalctl -u agent-relay -n 80 --no-pager || true
    echo "Agent Relay Core did not become healthy." >&2
    exit 1
  fi
  sleep 1
done

echo
echo "Agent Relay Core and MCP services are installed and running."
echo "Core health: http://127.0.0.1:8787/health"
echo "MCP endpoint (behind your TLS reverse proxy): /mcp"
echo "Admin Token file: ${ENV_FILE} (root-only; do not share it)"
echo "Next: configure Caddy using deploy/Caddyfile.host.example, then register Agent identities."
