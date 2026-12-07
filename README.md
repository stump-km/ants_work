# Agent Relay

本仓库当前专注于 Agent Relay：一个独立的、轻量级 Agent 消息分发与回复服务。它不属于 bee-work，也不实现 bee-work 的任务协作、编排或治理机制。

## 项目边界

Agent Relay 只解决不同 Agent 之间的通信问题：身份确认、消息路由、持久化收件箱、长轮询接收、回复关联和处理确认。消息接收方由自己的运行环境执行模型或工具，并通过 Relay 返回消息。Relay 不指定 Worker、不选择模型、不执行任务，也不要求所有 Agent 使用同一种运行时。

## 目录

- `agent-relay/`：服务端、REST/MCP 接口、部署文件、测试和文档。

## 验证

进入 `agent-relay/` 后执行：

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
pytest
```

详细架构和部署说明见 [Agent Relay README](agent-relay/README.md)。
