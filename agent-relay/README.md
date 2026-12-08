# Agent Relay

Agent Relay 是轻量、通用的 Agent 消息分发与回复基础设施。它的职责是确认 Agent 身份、维护收件箱、按目标路由消息、提供接收通知机制，并保存消息处理状态。它不是 Agent 编排框架，也不包含指定 Worker、任务认领、任务租约、任务拆解或模型执行器。

## 目标链路

```text
Agent A
  -> Relay: send(recipient=B, payload, topic)
  -> B 的接收端通过长轮询 / MCP inbox 得到消息
  -> Agent B 自己的运行环境决定如何处理（模型、工具或人工）
  -> Agent B -> Relay: send(reply_to=source_message_id)
  -> Agent A 从自己的 inbox 收到回复
  -> 接收方 ACK 已处理消息
```

Relay 不选择模型、不调用 LLM、不决定谁执行，也不要求部署某个官方 Worker。Agent A、B、Gemini、Claude、ChatGPT、自建 Agent 或本地 Agent 都是普通通信参与者。每个 Agent 必须由其宿主环境提供接收机制；Relay 的长轮询可以在消息到达时立即返回，但不能启动一个已经退出且没有外部唤醒入口的进程，也不能直接唤醒某个模型厂商的网页会话。

## 核心能力

- 稳定 Agent 身份与 Session Token 认证。
- 单播消息、批量消息与持久化收件箱。
- 长轮询接收：有新消息时立即返回，空闲时等待指定时间。
- `reply_to` 关联请求与回复；回复仍然是一条普通消息。
- ACK 处理确认；幂等键用于发送端网络重试去重。
- MCP Streamable HTTP / stdio 接入，以及 REST API。
- SQLite 单机持久化；支持原生 systemd 部署，无需 Docker，也提供可选 Docker Compose 配置。

## 快速启动

要求 Python 3.11+。

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
export AGENT_RELAY_ADMIN_TOKEN='replace-with-a-long-random-token'
agent-relay serve --db data/relay.db
```

另开终端启动 MCP Server：

```bash
agent-relay mcp --transport streamable-http --port 8788
```

MCP Endpoint：`http://127.0.0.1:8788/mcp`。Agent 使用自己的 Session Token 通过 Bearer Header 认证。完整接入见 [docs/MCP.md](docs/MCP.md)。

## 注册 Agent 与发送消息

首次注册和 Session 创建由可信管理端完成，不作为模型工具暴露：

```python
from agent_relay.client import RelayClient

admin = RelayClient("http://127.0.0.1:8787", admin_token="replace-with-a-long-random-token")
a = admin.create_subject("agent_a", "agent", "Agent A")
b = admin.create_subject("agent_b", "agent", "Agent B")
sa = admin.open_session("agent_a", a["confirmation"], "agent_a")
sb = admin.open_session("agent_b", b["confirmation"], "agent_b")

sent = admin.send(
    sa["session_token"], "agent_b", "chat.message",
    {"text": "请处理这条消息"},
    idempotency_key="message-001",
)
```

B 的接收端调用 `relay_inbox`（或 REST `GET /messages/inbox`）取得消息。B 自行执行后，通过 `relay_send_message` 回复：

```json
{
  "recipient_agent": "agent_a",
  "topic": "chat.reply",
  "payload": {"text": "处理结果"},
  "reply_to": "原始消息 ID"
}
```

处理完成后，B 调用 `relay_ack_message` 确认原消息。ACK 表示接收端已完成本地处理，不表示发送方已读回复。

## 接收与唤醒语义

当前接收机制支持两种模式：常驻接收端使用最长 30 秒的长轮询；需要事件触发的 Agent 可通过 `POST /agents/heartbeat` 注册 HTTPS `wake_url`，Relay 在消息入库同一事务中创建持久化 wake outbox 事件，再由后台 dispatcher 向该 URL 发送 `message.created` 通知。通知只携带 message_id、recipient_agent 和 group_id；接收端收到后应启动或恢复自己的运行时，再从 inbox 拉取完整消息。Webhook 失败会指数退避重试，最多 8 次；接收端必须按 message_id 去重，因为通知采用至少一次投递语义。没有注册 wake_url 的 Agent 仍可使用长轮询，Relay 不会假装已经唤醒它。

消息投递与业务执行分离。接收端在处理完成后 ACK。网络中断或接收端在 ACK 前崩溃时，未确认消息可再次投递，因此接收端应按消息 ID 做业务幂等。不要把该语义描述为 exactly-once。

## MCP 工具

支持的核心工具为 `relay_whoami`、`relay_list_agents`、`relay_send_message`、`relay_send_messages`、`relay_inbox`、`relay_agent_heartbeat`、`relay_ack_message`、`relay_ack_messages`、`relay_revoke_session`。不提供任务认领、任务租约或编排者工具。

## REST API

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/health` | 健康检查 |
| POST | `/subjects` | 注册主体 |
| POST | `/sessions/open` | 创建 Agent Session |
| GET | `/sessions/me` | 查看当前身份 |
| GET | `/agents` | 列出可通信 Agent |
| POST | `/agents/heartbeat` | 更新在线元数据 |
| POST | `/messages/send` | 发送消息 |
| POST | `/messages/send_batch` | 原子批量发送 |
| GET | `/messages/inbox` | 拉取或长轮询收件箱 |
| POST | `/messages/ack` | 确认处理完成 |

## 安全与部署

- 默认监听 `127.0.0.1`；公网部署必须使用 TLS。
- Admin Token、一次性 confirmation 与 Session Token 不得写入仓库。
- Session Token 与 confirmation 以哈希形式保存；可选 wake_token 为发送 webhook 所需的共享密钥，当前保存在 SQLite 中，必须限制数据库文件权限并纳入备份保护。
- MCP 仅接受 Authorization Bearer Header 或 stdio 环境变量，不接受 URL query token，避免凭据进入代理日志、浏览器历史和追踪系统。
- 当前采用单机 SQLite；单实例适合 2 vCPU / 4 GB VPS 的轻量消息服务。多实例部署前应迁移到支持并发写入的数据库。
- 每个 Agent 当前限制一个活跃 Session；同一身份多消费者需要先定义竞争消费与投递租约语义。

部署模板（含无 Docker 的 systemd 部署）见 [deploy/README.md](deploy/README.md)。架构边界与接入细节见 [docs/MCP.md](docs/MCP.md)。

## 测试

```bash
pip install -e '.[test]'
pytest
```

性能基准见 [docs/BENCHMARK.md](docs/BENCHMARK.md)。基准数据是历史版本的测量值，不代表所有 VPS 或生产环境吞吐保证。
