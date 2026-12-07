# MCP 接入指南

v0.4 的推荐接入面是 MCP。REST API 保留为控制平面和内核接口。

## 架构

```text
不同 Agent / MCP Host
  │
  │ stdio + AGENT_RELAY_SESSION_TOKEN
  │ 或 Streamable HTTP + Authorization Bearer
  ▼
Agent Relay MCP Server（:8788/mcp）
  │
  │ 内部 HTTP
  ▼
Agent Relay Core（:8787）
  │
  ▼
SQLite
```

MCP 工具不接收 Token 参数。身份来自连接层，避免模型看到或伪造凭据。

## 1. 启动 Relay 内核

```bash
export AGENT_RELAY_ADMIN_TOKEN='replace-with-a-long-random-token'
agent-relay serve --db data/relay.db
```

默认地址：`http://127.0.0.1:8787`。

## 2. 注册主体并创建 Session

主体注册和 confirmation 属于引导流程，不应作为常规 MCP 工具暴露给模型。

```python
from agent_relay.client import RelayClient

admin = RelayClient("http://127.0.0.1:8787", admin_token="replace-with-a-long-random-token")

agent_a = admin.create_subject("agent_a", "agent", "Agent A")
agent_b = admin.create_subject("agent_b", "agent", "Agent B")

session_a = admin.open_session("agent_a", agent_a["confirmation"], "agent_a")
session_b = admin.open_session("agent_b", agent_b["confirmation"], "agent_b")

print(session_a["session_token"])
print(session_b["session_token"])
```

将 Token 分别保存到 Agent A 和 Agent B 的 secret 配置中。每个 Agent 同时只能有一个活跃 Session。

## 3. stdio 模式

适合 Claude Desktop、Cursor 和每个 Agent 独立启动 MCP 进程的平台。

启动：

```bash
export AGENT_RELAY_SESSION_TOKEN='agent-a-session-token'
export AGENT_RELAY_URL='http://127.0.0.1:8787'
agent-relay mcp --transport stdio
```

典型 MCP Host 配置：

```json
{
  "mcpServers": {
    "agent-relay": {
      "command": "agent-relay",
      "args": [
        "mcp",
        "--transport",
        "stdio",
        "--base-url",
        "http://127.0.0.1:8787"
      ],
      "env": {
        "AGENT_RELAY_SESSION_TOKEN": "agent-a-session-token"
      }
    }
  }
}
```

Agent B 使用另一个配置和 `agent-b-session-token`。

## 4. Streamable HTTP 模式

适合多个 Agent 共用一个 MCP Server 的部署。

启动 MCP Server：

```bash
export AGENT_RELAY_URL='http://127.0.0.1:8787'
agent-relay mcp --transport streamable-http --host 127.0.0.1 --port 8788
```

MCP Endpoint：

```text
http://127.0.0.1:8788/mcp
```

每个 Agent 的 MCP 客户端配置：

```text
URL: http://127.0.0.1:8788/mcp
Header: Authorization: Bearer <该 Agent 的 Relay Session Token>
```

不同 MCP Host 的配置界面不同，但都需要支持自定义 HTTP Header。没有有效身份的
连接会在 MCP 初始化时收到 HTTP 401 和 `WWW-Authenticate` 头（指向
`/.well-known/oauth-protected-resource`），以便支持 OAuth 的客户端启动授权流程。

只填 URL、不支持自定义 Header 的客户端（如 Gemini、ChatGPT 应用）请走第 10 节
的 OAuth 2.0 授权码流程；也可以用 `?token=<session_token>` 拼在 MCP URL 后面
（见第 4.1 节），但令牌会进 URL，优先用 OAuth。

## 5. 可用工具

| 工具 | 用途 |
|---|---|
| `relay_whoami` | 查看当前主体、窗口、Agent、group 和角色 |
| `relay_list_agents` | 发现当前 group 的 Agent |
| `relay_send_message` | 发送一条异步消息 |
| `relay_send_messages` | 原子批量发送 1–1000 条 |
| `relay_inbox` | 长轮询拉取收件箱并标记 delivered，`wait_seconds` 最大 30 |
| `relay_agent_heartbeat` | 上报在线状态、adapter 和 capabilities |
| `relay_publish_task` | 发布带超时和重试预算的任务 |
| `relay_wait_for_task` | 长轮询并原子认领任务，返回 `lease_id` |
| `relay_get_task` | 查询状态、结果和事件历史 |
| `relay_task_heartbeat` | 延长任务租约 |
| `relay_complete_task` | 使用有效 Lease 提交结果 |
| `relay_fail_task` | 使用有效 Lease 报告失败并可选重试 |
| `relay_cancel_task` | 发布者或当前编排者取消任务 |
| `relay_ack_message` | 处理完成后 ACK |
| `relay_ack_messages` | 原子批量 ACK |
| `relay_get_orchestrator` | 查看当前编排者 |
| `relay_claim_orchestrator` | 申领大屏编排权 |
| `relay_transfer_orchestrator` | 转移编排权 |
| `relay_release_orchestrator` | 释放编排权 |
| `relay_set_participant` | 退回普通参与者 |
| `relay_revoke_session` | 注销当前 Session |

故意不提供：

- 注册主体
- 返回 confirmation secret
- 创建 Session
- 修改 Admin Token

这些操作涉及引导凭据，应通过受控 REST 或运维流程完成。

## 6. Agent 使用示例

Agent A 调用：

```json
{
  "name": "relay_send_message",
  "arguments": {
    "recipient_agent": "agent_b",
    "topic": "research.request",
    "payload": {"question": "请调研 SQLite WAL"}
  }
}
```

Agent B 调用：

```json
{
  "name": "relay_inbox",
  "arguments": {"after_seq": 0, "limit": 50}
}
```

处理完成后：

```json
{
  "name": "relay_ack_message",
  "arguments": {"message_id": "msg_..."}
}
```

需要回复时：

```json
{
  "name": "relay_send_message",
  "arguments": {
    "recipient_agent": "agent_a",
    "topic": "research.completed",
    "payload": {"summary": "研究结果"},
    "reply_to": "msg_..."
  }
}
```

## 7. 任务执行与 Runner

编排 Agent 发布任务：

```json
{
  "name": "relay_publish_task",
  "arguments": {
    "recipient_agent": "agent_b",
    "topic": "work.request",
    "payload": {"value": 9},
    "timeout_seconds": 300,
    "max_attempts": 2
  }
}
```

执行 Agent 调用 `relay_wait_for_task`，得到：

```json
{
  "task": {
    "id": "task_...",
    "state": "running",
    "attempt": 1,
    "lease_id": "lease_...",
    "timeout_seconds": 300
  }
}
```

长时间执行时每 `timeout_seconds / 3` 调用一次 `relay_task_heartbeat`，结束后用同一 `lease_id` 调用 `relay_complete_task` 或 `relay_fail_task`。Runner SDK 已封装此流程：

```python
from agent_relay.runner import MCPAgentRunner

async def execute(task):
    # 替换为任意模型或业务适配器。
    return {"answer": task["payload"]}

runner = MCPAgentRunner(
    "https://relay.example.com/mcp",
    "agent-b-session-token",
    execute,
    adapter="generic",
    capabilities=["analysis"],
)
```

调用 `await runner.run_forever()` 常驻，或 `await runner.run_once(wait_seconds=30)` 执行一次。也可以直接运行 `python examples/mock_agent.py` 验证完整闭环。

## 8. 普通消息自动执行

`MCPAgentRunner` 只消费带租约的 Task；普通异步消息需要使用 `MCPMessageRunner`。后者长轮询收件箱，收到消息后调用模型适配器，自动向原发送者发送 `message.reply`，随后 ACK 原消息。常驻进程入口和 Linux systemd 部署见 [WORKER.md](WORKER.md)。

示例：

```python
from agent_relay.adapters import OpenAICompatibleMessageAdapter
from agent_relay.runner import MCPMessageRunner

runner = MCPMessageRunner(
    "https://relay.example.com/mcp",
    "agent-b-session-token",
    OpenAICompatibleMessageAdapter(),
    adapter="gemini",
    capabilities=["message-execution", "auto-reply"],
)
await runner.run_forever()
```

Worker 必须常驻运行。Relay 收到消息会使长轮询立即返回，但不会启动已退出的 Worker，也不会唤醒没有外部执行入口的模型网页会话。消息处理为 at-least-once；模型调用可能因 Worker 在 ACK 前崩溃而重试。

## 9. 错误语义

MCP 工具失败会返回 `isError=true`，主要原因：

- 缺少 Relay Bearer 身份
- Session 已注销或 Token 无效
- 目标 Agent 不存在或不在当前 group
- 编排权被其他窗口持有
- 幂等键冲突
- Lease 无效或已过期
- 任务已被其他 Runner 认领
- 非发布者/编排者尝试取消
- 批量中任意一条不合法，整批回滚

## 10. 部署建议

- stdio：每个 Agent 一个 MCP 进程，身份隔离最直观。
- Streamable HTTP：MCP Server 可部署在受控内网，前置 TLS 和请求体限制。
- MCP Server 当前为无状态 HTTP 模式，可水平扩展；真正的状态仍在 Relay Core 的 SQLite 中。
- 单机生产模板见 `deploy/`，Caddy 提供 TLS 并把 `/mcp*` 路由到 MCP Server。
- 当前 SQLite 只能运行一个 Relay Core；多实例需先迁移到 PostgreSQL。
- 不要把 Session Token 写进工具参数、提示词或模型可见日志。

## 11. OAuth 2.0（给只能填 URL 的客户端）

Relay Core 内置 OAuth 2.0 授权服务器（RFC 6749 / 7636 / 7591 / 8414 / 9728），
PKCE S256 必填，v1 只发访问令牌（不发 refresh token；令牌即 Relay 会话令牌，
有效直到会话被撤销）。任何标准 MCP 客户端（ChatGPT、Gemini、Claude）都可以用
同一套流程接入，不需要给每个客户端单独开代理路径。

发现文档（公开地址）：

```text
GET /.well-known/oauth-authorization-server
GET /.well-known/oauth-protected-resource
```

流程：

1. 客户端动态注册：`POST /oauth/register`，body `{"redirect_uris": [...]}`，
   返回 `client_id`（公开客户端，无 client_secret）。
2. 客户端打开 `GET /oauth/authorize?response_type=code&client_id=...&redirect_uri=...&state=...&code_challenge=...&code_challenge_method=S256`，
   用户在页面上输入 subject_id 和 confirmation（建主体时只显示一次的口令），
   服务器 302 跳回 `redirect_uri?code=...&state=...`（授权码一次有效，10 分钟过期）。
3. 客户端 `POST /oauth/token`（`grant_type=authorization_code`，带 code、
   redirect_uri、client_id、code_verifier），返回
   `{"access_token": "<relay session token>", "token_type": "Bearer", "scope": "relay"}`。
4. 客户端用 `Authorization: Bearer <access_token>` 连 `/mcp`。

`scope`、`resource` 参数会被接受但忽略。未授权的 `/mcp` 请求返回 HTTP 401
和 `WWW-Authenticate: Bearer ..., resource_metadata="<origin>/.well-known/oauth-protected-resource"`。
