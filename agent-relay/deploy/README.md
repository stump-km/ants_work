# 云服务器部署

## 生产

```bash
cp .env.example .env
# 修改 AGENT_RELAY_ADMIN_TOKEN 和 RELAY_SITE
docker compose up -d --build
```

Caddy 自动申请 TLS。公网入口：

```text
https://relay.example.com/mcp       MCP
https://relay.example.com/health   健康检查
https://relay.example.com/docs      REST 控制面
```

Agent 配置：

```text
URL: https://relay.example.com/mcp
Header: Authorization: Bearer <agent-session-token>
```

## 本地验证

本地覆盖文件使用 Docker Compose 2.24.4+ 的 `!override` 标签。

```bash
cp .env.example .env
docker compose -f compose.yaml -f compose.local.yaml up -d --build
```

入口：

```text
http://localhost:8080/mcp
http://localhost:8080/health
```

## 数据

SQLite 保存在 `relay-data` volume。备份：

```bash
docker compose exec relay python -c "import sqlite3; c=sqlite3.connect('/app/data/relay.db'); c.execute(\"VACUUM INTO '/app/data/backup.db'\")"
docker compose cp relay:/app/data/backup.db ./backup.db
```

当前部署是单实例 SQLite。不要运行多个 Relay Core 副本共享同一数据库文件；多实例需要先迁移到 PostgreSQL。
