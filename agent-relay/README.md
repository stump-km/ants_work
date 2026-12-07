# Agent Relay

一个云端部署的 **通用 Agent 通信与任务网关**。MCP 是标准接入面，REST 是控制平面；Agent Relay 只负责：

- 主体确认与窗口会话
- Agent 注册、能力描述、在线状态与定向消息
- 长轮询唤醒、异步收件箱与处理确认
- 任务发布、原子认领、租约心跳、超时重试、取消与结果回报
- “大屏 / 编排者”角色及编排权转移

当前为 v0.4：底层使用 SQLite 持久化，包含单机 Compose/Caddy 部署、批量消息路径和可复现基准。Gemini、Claude、Codex 等模型都只是可选适配器，不出现在 Relay Core。仍不包含任务拆解、DAG、共享记忆或自由 Agent 协作。

## 核心模型

```text
Subject（稳定身份：人 / Agent / 服务）
  └── Session（一个窗口）
        ├── agent_id（这个窗口当前代理哪个 Agent）
        ├── role（participant / orchestrator）
        └── session_token（确认主体后签发）
```

**窗口不是主体，大屏外观也不是权限。**

- `Subject` 决定“我是谁”。
- `Session` 决定“这个窗口当前以谁的身份运行”。
- `role` 决定界面和会话角色。
- `orchestration_grants` 决定谁真正拥有编排权。

同一主体可以打开多个窗口，但**每个 Agent 同时只能有一个活跃窗口**，避免同一收件箱被重复消费。窗口可以切换到另一个已确认主体；切换时还必须重新确认当前 Agent，随后旧 Session Token 立即失效并释放编排权。

## 快速开始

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

MCP Endpoint 为 `http://127.0.0.1:8788/mcp`。每个 Agent 通过 `Authorization: Bearer <Relay Session Token>` 绑定身份；Token 不会作为工具参数暴露给模型。

完整接入方式见 [docs/MCP.md](docs/MCP.md)。

另开终端运行完整演示：

```bash
python -m agent_relay demo
```

API 文档：

- Swagger UI：`http://127.0.0.1:8787/docs`
- OpenAPI JSON：`http://127.0.0.1:8787/openapi.json`

## 最小通信流程

```python
from agent_relay.client import RelayClient

admin = RelayClient(admin_token="replace-with-a-long-random-token")

# 每个主体只需注册一次；confirmation 只返回一次，必须安全保存。
a = admin.create_subject("agent_a", "agent", "Agent A")
b = admin.create_subject("agent_b", "agent", "Agent B")

session_a = admin.open_session("agent_a", a["confirmation"], "agent_a", a["confirmation"])
session_b = admin.open_session("agent_b", b["confirmation"], "agent_b", b["confirmation"])

# A 给 B 发消息，不阻塞等待 B 完成。
sent = admin.send(
    session_a["session_token"],
    recipient_agent="agent_b",
    topic="research.request",
    payload={"question": "请调研一个主题"},
    idempotency_key="request-001",
)

# B 拉取收件箱；拉取会把 pending 标记为 delivered。
inbox = admin.inbox(session_b["session_token"])
for message in inbox["messages"]:
    print(message["topic"], message["payload"])
    # 业务处理完成后 ACK；ACK 不表示消息发送成功，只表示本地处理完成。
    admin.ack(session_b["session_token"], message["id"])
```

B 可以通过 `reply_to` 回复 A：

```python
admin.send(
    session_b["session_token"],
    recipient_agent="agent_a",
    topic="research.completed",
    payload={"summary": "结果……"},
    reply_to=sent["id"],
)
```

## 大屏与编排权

A 窗口成为大屏：

```python
admin.claim_orchestrator(session_a["session_token"])
print(admin.orchestrator(session_a["session_token"]))
```

同一 group 同时只能有一个编排者。其他窗口会收到 `409`，必须显式转移：

```python
admin.transfer_orchestrator(session_a["session_token"], session_b["session_id"])
```

释放：

```python
admin.release_orchestrator(session_b["session_token"])
```

退回普通参与者：

```python
admin.set_participant(session_b["session_id"], session_b["session_token"])
```

## 窗口主体转换

```python
new_session = admin.change_subject(
    session_id=window_a["session_id"],
    token=old_token,
    subject_id="user_02",
    confirmation=user_02_confirmation,
    agent_confirmation=agent_a_confirmation,
)
# 必须改用 new_session["session_token"]；旧 token 已失效。
```

转换后窗口保持同一个 `session_id`，但：

- 主体变为新主体；
- 角色重置为 `participant`；
- 编排权被释放；
- 旧 Token 立即失效；
- 新 Token 返回。

## 任务闭环

编排窗口发布任务：

```python
task = admin.publish_task(
    session_a["session_token"],
    recipient_agent="agent_b",
    topic="research.request",
    payload={"question": "请调研一个主题"},
    timeout_seconds=300,
    max_attempts=2,
    idempotency_key="task-001",
)
```

通用 Runner 认领并执行任务：

```python
import asyncio
from agent_relay.runner import MCPAgentRunner

async def execute(task):
    # 在这里接入任意模型或业务适配器；Core 不依赖模型厂商。
    return {"answer": "任务结果"}

runner = MCPAgentRunner(
    "http://127.0.0.1:8788/mcp",
    session_b["session_token"],
    execute,
    adapter="generic",
    capabilities=["research"],
)
asyncio.run(runner.run_forever())
```

任务状态：`queued → running → succeeded / failed`，超时或显式失败且仍有预算时回到 `queued` 并记录 `retrying` 事件。Runner 每 `timeout_seconds / 3` 续租；过期 Lease 的迟到结果会被拒绝。任务完成后，绑定 Agent 的发布者会收到 `task.completed` 或 `task.failed` 消息；人类窗口通过 `relay_get_task` 查询结果。

## API

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/health` | 健康检查 |
| POST | `/subjects` | 注册主体，返回一次性确认密钥 |
| POST | `/sessions/open` | 确认主体并打开窗口 |
| GET | `/sessions/me` | 查看当前 Token 对应窗口 |
| GET | `/sessions/{id}` | 查看当前窗口 |
| POST | `/sessions/{id}/subject` | 转换窗口主体 |
| POST | `/sessions/{id}/revoke` | 注销窗口并释放编排权 |
| POST | `/sessions/{id}/role` | 退回普通参与者 |
| GET | `/orchestrator` | 查询当前编排者 |
| POST | `/orchestrator/claim` | 申领编排权 |
| POST | `/orchestrator/transfer` | 转移编排权 |
| POST | `/orchestrator/release` | 释放编排权 |
| GET | `/agents` | 查询本组 Agent、能力和在线状态 |
| POST | `/agents/heartbeat` | 更新 Agent 在线状态和元数据 |
| POST | `/messages/send` | 发送异步消息 |
| POST | `/messages/send_batch` | 原子批量发送，最多 1000 条 |
| GET | `/messages/inbox` | 长轮询拉取并标记送达，最多 1000 条 |
| POST | `/messages/ack` | 确认处理完成 |
| POST | `/messages/ack_batch` | 原子批量 ACK，最多 1000 条 |
| POST | `/tasks` | 发布可执行任务 |
| GET | `/tasks/wait` | 长轮询并原子认领下一个任务 |
| GET | `/tasks/{id}` | 查询任务状态、结果和事件 |
| POST | `/tasks/{id}/heartbeat` | 续租 |
| POST | `/tasks/{id}/complete` | 提交结果 |
| POST | `/tasks/{id}/fail` | 失败并可选重试 |
| POST | `/tasks/{id}/cancel` | 发布者或编排者取消 |

除 `/health` 外，所有接口都需要认证：

- 注册主体：`X-Admin-Token`
- 其他接口：`Authorization: Bearer <session_token>`

服务端从 Session Token 推导发送主体，不信任客户端传入的 `sender`。

## 消息状态

```text
pending → delivered → processed
```

- `pending`：已写入队列，接收方尚未拉取。
- `delivered`：接收方已拉取，不代表业务完成。
- `processed`：接收方已 ACK，且 ACK 只能由目标 Agent 的会话发起。

`idempotency_key` 可防止网络重试造成重复发送。同一个 key 只能由同一个 Session 使用，并且请求内容必须完全一致；内容不同会返回 `409`。

批量发送支持 `compact: true`，只返回消息 ID，适合高吞吐生产者。批量接口要么全部成功，要么全部回滚。

## 安全边界

- 默认只监听 `127.0.0.1`。
- 主体确认密钥和 Session Token 只保存 SHA-256 哈希。
- 管理 Token 必须通过环境变量或命令行提供，不写入仓库。
- 跨不可信网络部署时，必须在服务前加 TLS 和认证网关。
- 当前版本是单 group 模型，不提供跨组织多租户隔离。
- Agent 绑定和主体切换都必须提供 Agent confirmation，防止其他主体冒充 Agent 收件。
- 每个 Agent 同时只能有一个活跃 Session；需要多消费者时必须重新设计 delivery/lease 模型。
- 确认失败按 IP + Subject 限流；反向代理场景必须正确传递可信客户端地址。
- 请求体默认限制 1 MiB，单条 payload 限制 256 KiB；没有 Content-Length 的分块请求仍应由网关限制。
- 任务支持租约超时、有限重试和取消，但没有死信队列、DAG、WebSocket 或持久订阅；消息仍通过 `after_seq` 游标长轮询。
- SQLite 适合单机部署；跨机器多实例应先迁移到 PostgreSQL。Compose 模板只运行一个 Relay Core。
- 完整风险与修复记录见 [docs/REVIEW.md](docs/REVIEW.md)。
- MCP 是推荐接入面；管理凭据和 confirmation 不暴露为模型工具。

## 测试

```bash
pip install -e '.[test]'
pytest
```

## 性能与打磨记录

- 单条 HTTP 链路：约 **2.7×**。
- 1000 条一批的端到端批量链路：约 **136×**（对比 v0.1 单条链路）。
- 自动化测试：9 → **32** 项，包含 MCP Streamable HTTP、stdio、长轮询、任务租约与 Runner 端到端测试。
- 核心代码没有减半：安全不变量和批量路径增加了实现，未用删功能或压缩代码凑数。

复现基准：

```bash
pip install -e '.[test]'
python benchmarks/benchmark.py --messages 300 --batch-messages 10000 --runs 3
```

详细口径见 [docs/BENCHMARK.md](docs/BENCHMARK.md)，架构复审见 [docs/REVIEW.md](docs/REVIEW.md)。

## 云端部署

生产环境使用 Compose + Caddy：

```bash
cd deploy
cp .env.example .env
# 设置 AGENT_RELAY_ADMIN_TOKEN 和 RELAY_SITE=https://你的域名
docker compose up -d --build
```

本地验证使用 `docker compose -f compose.yaml -f compose.local.yaml up -d --build`。详见 [deploy/README.md](deploy/README.md)。

## Docker

```bash
docker build -t agent-relay .
docker run --rm -p 8787:8787 \
  -e AGENT_RELAY_ADMIN_TOKEN='replace-with-a-long-random-token' \
  -v agent-relay-data:/app/data \
  agent-relay
```

## 普通消息自动执行

普通消息的自动消费、模型调用、自动回复与 ACK 由独立常驻 Worker 提供，不属于 Relay Core 的职责。部署和验收见 [docs/WORKER.md](docs/WORKER.md)。Worker 支持 OpenAI-compatible 模型接口，也可注入自定义模型适配器。消息处理采用 at-least-once 语义。

## 目录

```text
agent_relay/
  app.py       API、认证、编排权和消息路由
  db.py       SQLite schema 和事务
  client.py    同步客户端
  runner.py    任务 Runner 与消息 Worker SDK
  adapters.py  OpenAI-compatible 模型适配器
  worker.py    常驻消息 Worker 入口
  __main__.py  serve / mcp / demo 命令
tests/         自动化验收测试
benchmarks/    可复现 HTTP 基准
docs/         MCP 接入、架构复审与性能报告
examples/      双 Agent 示例与 Mock Agent
deploy/        Compose、Caddy 与部署说明
```

## 设计取舍

这个项目不试图成为通用 Multi-Agent 框架。第一版只验证一条最短链路：

> 已确认主体 → 打开窗口 → 取得编排权（可选）→ 发消息 → 目标 Agent 收件箱 → 处理确认。

需要任务拆解、共享任务板、租约恢复或复杂 UI 时，应在上层增加独立模块，而不是继续膨胀通信内核。
