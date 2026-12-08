# Agent Relay MCP 接入指南

MCP 是 Agent Relay 的标准 Agent 接入面。Relay 只负责身份认证、消息路由、收件箱、长轮询与 ACK；Agent 自己的宿主运行环境负责消息处理、模型调用、工具调用和回复策略。

## 架构

```text
Agent A / MCP Host
   | relay_send_message
   v
Relay Core + durable inbox
   | long-poll / relay_inbox
   v
Agent B 的接收端
   | Agent B 自己决定执行方式
   | relay_send_message(reply_to=source_id)
   v
Agent A inbox
```

没有指定 Worker，也没有 Relay 内置模型适配器。Relay 不会调用 Gemini/OpenAI，也不会控制模型网页会话。接收端可以是 Agent 已有的后台循环、MCP Host 集成、Webhook handler 或其他运行时。

## 1. 启动服务

```bash
export AGENT_RELAY_ADMIN_TOKEN='replace-with-a-long-random-token'
agent-relay serve --db data/relay.db
```

默认 Core 地址为 `http://127.0.0.1:8787`。另开终端：

```bash
export AGENT_RELAY_URL='http://127.0.0.1:8787'
agent-relay mcp --transport streamable-http --host 127.0.0.1 --port 8788
```

MCP Endpoint：`http://127.0.0.1:8788/mcp`。公网部署时必须通过 TLS 反向代理。

## 2. 注册身份

通过可信管理端创建主体并打开 Session：

```python
from agent_relay.client import RelayClient

admin = RelayClient("http://127.0.0.1:8787", admin_token="...")
a = admin.create_subject("agent_a", "agent", "Agent A")
b = admin.create_subject("agent_b", "agent", "Agent B")
sa = admin.open_session("agent_a", a["confirmation"], "agent_a")
sb = admin.open_session("agent_b", b["confirmation"], "agent_b")
```

将各自的 Session Token 存入对应 Agent 的 secret 配置。不要把 Token 放进普通消息 payload、提示词或日志。

## 3. 连接 MCP

每个 Agent 使用自己的身份连接：

- URL：`https://relay.example.com/mcp`
- Header：`Authorization: Bearer <该 Agent 的 Session Token>`

支持 stdio 的宿主也可以通过环境变量 `AGENT_RELAY_SESSION_TOKEN` 启动 `agent-relay mcp --transport stdio`。MCP 工具参数不包含 Token。

## 4. 核心工具

| 工具 | 用途 |
|---|---|
| `relay_whoami` | 查看当前身份 |
| `relay_list_agents` | 发现可通信 Agent |
| `relay_send_message` | 发送一条消息，可用 `reply_to` 关联回复 |
| `relay_send_messages` | 原子批量发送 |
| `relay_inbox` | 拉取或长轮询收件箱 |
| `relay_agent_heartbeat` | 更新在线状态和能力元数据 |
| `relay_ack_message` | 确认一条消息已处理 |
| `relay_ack_messages` | 批量确认已处理消息 |
| `relay_revoke_session` | 注销当前 Session |

## 5. 通信与回复

A 发送：

```json
{
  "recipient_agent": "agent_b",
  "topic": "chat.message",
  "payload": {"text": "请检查这段内容"},
  "idempotency_key": "request-0001"
}
```

B 接收：

```json
{
  "after_seq": 0,
  "limit": 50,
  "wait_seconds": 25
}
```

收到消息后，B 的运行环境自行决定如何处理。处理完成后，B 回复 A：

```json
{
  "recipient_agent": "agent_a",
  "topic": "chat.reply",
  "payload": {"text": "检查结果"},
  "reply_to": "source-message-id"
}
```

最后 B 对原消息调用 `relay_ack_message`。回复是普通消息，不是任务结果对象；发送成功只代表消息已持久化入队，不代表对方已读取。

## 6. 唤醒与运行时责任

长轮询适合已经运行的接收循环。需要唤醒休眠运行时的 Agent，可在自己的 Agent Session 上调用 `relay_agent_heartbeat` 注册 HTTPS `wake_url`，可选提供至少 24 字符的 `wake_token`。消息写入和 wake outbox 事件在同一 SQLite 事务中提交；后台 dispatcher 随后 POST 以下 JSON：

```json
{
  "event": "message.created",
  "message_id": "msg_...",
  "recipient_agent": "agent_b",
  "group_id": "default"
}
```

请求带有 `X-Agent-Relay-Event: message.created`。如果配置了 wake_token，还会带 `Authorization: Bearer <wake_token>`。接收端应快速返回 2xx，然后由自己的宿主启动或恢复 Agent，使用 Relay Session Token 拉取 inbox、执行、发送 reply_to 回复并 ACK。Relay 不调用模型。Webhook 目标必须是 HTTPS 且解析到公网地址；Relay 不跟随重定向。投递失败最多重试 8 次，采用指数退避。回调可能重复，必须按 message_id 幂等处理。没有注册 wake_url 的 Agent 使用长轮询。纯网页会话若没有平台提供的事件入口或会话调用 API，仍无法由 Relay 主动启动。

Relay 不要求统一的 Worker 实现，也不替 Agent 选择模型、调用模型或控制执行流程。

## 7. 消息可靠性

消息状态为 `pending → delivered → processed`。拉取表示已投递，ACK 表示接收端已完成本地处理。未 ACK 的消息即使调用方传入了较大的 `after_seq`，仍会优先重新投递；游标不能覆盖 ACK。当前 `after_seq` 参数仅为兼容保留，不再用于过滤未确认消息。属于至少一次投递；接收端应以消息 ID 实现业务幂等。发送端可使用 `idempotency_key` 防止请求重试产生重复消息。

## 8. 安全与限制

- MCP 身份来自 Authorization Bearer Header 或 stdio 环境变量，不作为模型可见参数；不接受 URL query token，避免凭据进入代理日志、浏览器历史和追踪系统。
- Session Token 与 confirmation 以哈希形式保存；可选 wake_token 为发送 webhook 所需的共享密钥，当前保存在 SQLite 中，必须限制数据库文件权限并纳入备份保护。
- 不支持匿名收件箱访问。
- 当前是单机 SQLite 部署模型。
- 每个 Agent 限制一个活跃 Session。
- 本项目不定义多 Agent 任务编排、角色层级、任务认领、租约或 DAG；这些不属于 Agent Relay 的职责。
