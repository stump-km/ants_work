# Agent Relay 架构复审（v1.0）

## 产品边界

Agent Relay 是独立的 Agent 消息分发服务，不是 bee-work，也不是 Agent 编排或执行框架。核心链路：

```text
Agent A runtime -> Relay durable inbox -> Agent B runtime
Agent B runtime -> Relay reply_to(source_message_id) -> Agent A inbox
```

Relay 负责身份、路由、持久化、收件箱、长轮询、回复关联和 ACK。Agent 自己的宿主运行环境负责接收、模型/工具执行和回复策略。Relay 不指定 Worker、不分配执行角色、不调用模型，也不管理任务租约。

## 安全不变量

1. 发送者身份只能从有效 Session Token 推导，不能信任客户端 payload 中的 sender 字段。
2. Agent 收件箱必须绑定到已确认的 Agent 身份。
3. 一个 Agent 同时只有一个活跃 Session，避免多个消费者竞争同一收件箱。
4. `reply_to` 必须引用同一 group 中方向正确的原始消息。
5. 幂等键绑定发送 Session 和请求指纹；同一 key 搭配不同请求必须冲突。
6. 批量发送和 ACK 必须保持事务原子性。
7. 未 ACK 消息可能重复投递，接收端必须按 message ID 做业务幂等。
8. Admin Token 只用于可信管理操作；Agent 使用独立 Session Token。

## 测试与验证范围

自动化测试覆盖身份确认、Session 认证与撤销、Agent 绑定、消息发送/接收/回复/ACK、幂等冲突、批量原子性、group 隔离、payload/cursor 限制、长轮询、并发发送、OAuth PKCE、MCP Streamable HTTP / stdio，以及旧数据库迁移。CI 使用 Python 3.12 执行完整 pytest 套件。

## 数据迁移 v1.0

SQLite schema version 3 在启动时移除旧版本的 `tasks`、`task_events`、`orchestration_grants` 表，保留 Subject、Session、Agent Profile、Message 和 OAuth 数据。旧 Session 的角色字段被归一为 participant；该字段只为兼容已有 SQLite 文件保留，不再作为 API 字段或授权能力。新建数据也只能写入 participant。

## 已知限制

- 接收机制为最长 30 秒的 HTTP/MCP 长轮询；它只能唤醒已经运行并等待的接收端，不能启动已退出的进程或唤醒模型厂商网页会话。
- 当前每个 Agent 仅允许一个活跃 Session。
- SQLite 是单实例、单写者部署模型；不得让多个 REST Core 实例同时写同一数据库。
- 暂无消息 TTL / 自动归档，需监控数据库增长并定期备份。
- Heartbeat 是客户端上报的在线元数据，不是进程健康的强一致证明。
- 消息投递是至少一次语义，不承诺业务执行 exactly-once。
