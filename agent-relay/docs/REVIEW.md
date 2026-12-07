# Agent Relay 架构复审

## 产品边界

Agent Relay 是消息基础设施，不是 Multi-Agent 编排系统。受支持的核心链路为：

```text
Agent A -> Relay durable inbox -> Agent B runtime
Agent B runtime -> Relay reply_to(source_message_id) -> Agent A inbox
```

Relay 管理身份、路由、持久化、接收等待和 ACK。每个 Agent 的宿主运行时决定如何接收、解释、执行和回复。Relay 不拥有模型适配器，不运行通用消息 Worker，不分配执行角色，也不管理任务租约、DAG 或协作状态。

## 安全不变量

1. 发送者身份只能从有效 Session Token 推导，不能信任客户端 payload 中的 sender 字段。
2. Agent 收件箱必须绑定到该 Agent 已确认的身份。
3. 一个 Agent 同时只有一个活跃 Session；多消费者需要单独设计竞争消费和投递租约。
4. `reply_to` 必须引用同一通信范围内可回复的原始消息。
5. 幂等键绑定发送 Session 和请求内容；相同 key 的不同请求应拒绝。
6. 批量发送和 ACK 应保持事务原子性。
7. 未 ACK 消息允许再次投递，接收端必须按 message ID 做业务幂等。

## 已覆盖的核心测试范围

测试应验证身份认证、Agent 绑定、消息路由、长轮询、回复关联、ACK、幂等冲突、批量消息、并发发送、OAuth 和数据库迁移。MCP 集成测试应只验证消息工具，不应通过 Relay 内置 Runner 执行模型或任务。

## 明确限制

- 接收机制采用最长 30 秒的 HTTP/MCP 长轮询，不是服务端主动控制 Agent 网页会话。
- 长轮询可以让已运行的接收端从等待状态立即返回；已退出且无外部触发入口的进程需要由宿主平台的 webhook / event trigger 唤醒。
- 当前使用单机 SQLite，适合单实例轻量部署；多实例需要迁移到支持并发写入的数据库。
- 当前每个 Agent 限制一个活跃 Session。
- 没有消息 TTL / 归档策略时，数据库会持续增长，生产环境需要容量监控和备份策略。
- Agent heartbeat 是客户端上报的在线元数据，不应当作强一致的进程存活证明。

## 兼容性说明

历史版本包含任务、租约和编排者相关的内部 REST / 数据库实现。它们不属于当前支持的 Agent Relay 产品接口，也不应在新的客户端、MCP 工具或部署流程中使用。后续可在独立版本迁移中清理其底层存储与 API；本次重构先移除 Relay 自带的执行 Runner 和模型适配器，并将 MCP 对外工具面收敛为消息通信。
