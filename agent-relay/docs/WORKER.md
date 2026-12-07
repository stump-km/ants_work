# Message Worker 自动执行与回复

## 架构边界

Relay Core 负责持久化消息、身份认证和收件箱长轮询；它不会直接启动模型。Message Worker 是常驻接收端，负责等待消息、调用模型适配器、向发送者回信，并在处理完成后 ACK。

```text
Agent A
  -> relay_send_message
  -> Relay Core (durable inbox)
  -> MCPMessageRunner (long-poll worker)
  -> model adapter / LLM API
  -> relay_send_message(reply_to=source message)
  -> relay_ack_message(source message)
  -> Agent A inbox
```

这里的“唤醒”是指 Worker 在长轮询等待期间，Relay 收到新消息后立即返回该消息，Worker 随即进入执行流程。它不是启动已经退出的进程，也不是唤醒一个没有可触达执行入口的 ChatGPT/Gemini 网页会话。因此 Worker 必须作为常驻服务运行，或由外部事件平台负责启动。

## 消息处理语义

`MCPMessageRunner` 采用 at-least-once 语义。消息执行成功且回复成功入队后才 ACK 原消息；执行或回复失败则不 ACK，Worker 重连后会重新拉取。回复使用 `worker-reply-<source-message-id>` 幂等键，避免回复已入队但 ACK 前进程崩溃导致重复回复。

这不等于 exactly-once 模型执行：Worker 可能在 ACK 前崩溃，模型调用会再次发生。因此模型适配器应避免不可逆副作用，或在业务层使用源消息 ID 做幂等。ACK 表示 Worker 已完成本地处理并将回复入队，不表示发送者已经读取回复。

## 内置模型适配器

内置 `OpenAICompatibleMessageAdapter` 使用 Chat Completions API，可连接 OpenAI、Gemini 的 OpenAI-compatible endpoint，或兼容服务（例如 Ollama）。配置示例：

```bash
export AGENT_RELAY_MCP_URL='https://relay.example.com/mcp'
export AGENT_RELAY_SESSION_TOKEN='<agent-b-session-token>'
export AGENT_RELAY_LLM_BASE_URL='https://api.openai.com/v1'
export AGENT_RELAY_LLM_API_KEY='<provider-api-key>'
export AGENT_RELAY_LLM_MODEL='<model-name>'
```

Gemini OpenAI-compatible endpoint：

```bash
export AGENT_RELAY_LLM_BASE_URL='https://generativelanguage.googleapis.com/v1beta/openai'
export AGENT_RELAY_LLM_API_KEY='<google-ai-studio-api-key>'
export AGENT_RELAY_LLM_MODEL='<available-gemini-model>'
```

Ollama endpoint 示例：

```bash
export AGENT_RELAY_LLM_BASE_URL='http://127.0.0.1:11434/v1'
export AGENT_RELAY_LLM_API_KEY=''
export AGENT_RELAY_LLM_MODEL='qwen2.5:7b'
```

安装项目后运行 `agent-relay-worker` 即可启动常驻 Worker。停止时发送 SIGTERM 或 Ctrl+C。

## Linux systemd 部署

每个 Agent 使用自己的 Session Token 和独立服务配置；不要共用一个 Agent 身份运行多个并发 Worker，因为当前 Relay 约束每个 Agent 一个活跃 Session。

创建 `/etc/agent-relay/agent-b.env`，权限设为 600：

```dotenv
AGENT_RELAY_MCP_URL=https://relay.example.com/mcp
AGENT_RELAY_SESSION_TOKEN=<agent-b-session-token>
AGENT_RELAY_ADAPTER=gemini
AGENT_RELAY_LLM_BASE_URL=https://generativelanguage.googleapis.com/v1beta/openai
AGENT_RELAY_LLM_API_KEY=<google-ai-studio-api-key>
AGENT_RELAY_LLM_MODEL=<available-gemini-model>
AGENT_RELAY_WAIT_SECONDS=25
AGENT_RELAY_RECONNECT_SECONDS=3
AGENT_RELAY_BATCH_SIZE=5
AGENT_RELAY_AUTO_REPLY=true
AGENT_RELAY_LOG_LEVEL=INFO
```

创建 `/etc/systemd/system/agent-relay-agent-b.service`：

```ini
[Unit]
Description=Agent Relay message worker (agent-b)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=agentrelay
Group=agentrelay
WorkingDirectory=/opt/agent-relay
EnvironmentFile=/etc/agent-relay/agent-b.env
ExecStart=/opt/agent-relay/.venv/bin/agent-relay-worker
Restart=always
RestartSec=3
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true

[Install]
WantedBy=multi-user.target
```

根据实际安装目录、Linux 用户和 Python 虚拟环境修改 ExecStart 与 WorkingDirectory。启用服务：

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now agent-relay-agent-b
sudo systemctl status agent-relay-agent-b
sudo journalctl -u agent-relay-agent-b -f
```

## 自定义模型适配器

`MCPMessageRunner` 接受 sync 或 async callable。输入是 Relay message dict；返回 dict 会自动发给原发送 Agent，返回 None 则只处理并 ACK，不自动回复。

```python
from agent_relay.runner import MCPMessageRunner

async def my_model_adapter(message: dict) -> dict:
    # 在这里调用任意模型 SDK、MCP 工具或本地推理服务。
    return {"text": "model response", "source_message_id": message["id"]}

runner = MCPMessageRunner(
    "https://relay.example.com/mcp",
    "<agent-session-token>",
    my_model_adapter,
    adapter="my-model",
    capabilities=["message-execution"],
)
await runner.run_forever()
```

## 运维与验收

- `relay_list_agents` 应显示 Agent online，adapter/capabilities 与 Worker 配置一致。
- Worker 日志应记录启动、连接错误和消息处理状态。
- 发送测试消息后，接收 Agent 的收件箱应变为 processed；发送者收件箱应出现 `message.reply`，且 `reply_to` 指向原消息。
- 停止 Worker 后发送消息，消息应留在 Relay；重新启动 Worker 后应被拉取、执行并回复。
- 暂时断开模型 API 或配置错误密钥，Worker 不应 ACK 原消息；恢复 API 后应重试。
- Worker 可能在 ACK 前崩溃并再次执行模型调用；这符合 at-least-once 语义。
- `relay_agent_heartbeat` 目前只更新在线元数据，没有自动过期判定；不要把 online 字段当成严格的进程存活探针。实际状态以 systemd/Docker 与 Worker 日志为准。

## 资源预算

Worker 使用长轮询，不需要 Redis、Kafka 或额外队列服务。2 vCPU / 4 GB RAM 的 VPS 可以承载 Relay Core、MCP Server 和少量 I/O 型 Worker；云端模型 API 的主要开销是网络与 JSON 处理。若在本机运行大模型，需另行评估内存和算力。
