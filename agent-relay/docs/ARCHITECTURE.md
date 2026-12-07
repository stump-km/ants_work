# 最小架构

## 边界

```text
不同 Agent / MCP Host
   │  stdio + Session Token
   │ 或 Streamable HTTP + Bearer Session Token
   ▼
Agent Relay MCP Server（标准工具接入面）
   │  内部 HTTP
   ▼
Agent Relay Core API ── SQLite
   │
   ├── Subjects：稳定身份
   ├── Sessions：窗口、主体、Agent 绑定、角色
   ├── Orchestration Grants：唯一编排者
   ├── Agent Profiles：adapter、capabilities、在线状态
   ├── Messages：定向异步消息与长轮询
   └── Tasks / Events：租约任务与审计事件
```

MCP 是 Agent 通信的推荐接入面，REST 保留为控制平面。其他工具型 MCP Server 仍由 Agent 按需调用。

## 认证链路

1. 管理员注册 Subject，服务返回一次性 confirmation secret。
2. 窗口用 confirmation secret 打开 Session；如果绑定 Agent，还必须提供该 Agent 的 confirmation。
3. 服务返回 session token；数据库只存哈希。
4. 每次请求由 token 找回 Session，再得到可信 subject_id。
5. 客户端不能通过请求体覆盖 sender_subject。
6. 认证与写操作在同一个 Store 锁和事务内完成，避免主体切换竞态。

## 编排权不变量

- 一个 group 最多一条 orchestration grant。
- 每个 Agent 最多一个活跃 Session，由部分唯一索引保证。
- `role=orchestrator` 不自动产生权限，必须同时持有 grant。
- 转移时在同一个 SQLite 写事务内更新 grant 和两个窗口角色。
- 切换 Session 主体时释放 grant，并把角色重置为 participant。
- 大屏 UI 只能调用 API，不能直接写权限状态。

## 消息语义

- 发送是持久化成功后立即返回，不等待接收方执行。
- 接收方通过游标轮询，服务端将 pending 改为 delivered。
- ACK 只允许目标 Agent 发起。
- 不承诺 exactly-once 业务执行；用 idempotency_key + 请求指纹去重发送，用 message_id 做业务幂等。
- 批量发送/ACK 是原子事务；快速发送路径使用 executemany，compact 模式只返回消息 ID。

## 任务执行不变量

- 任务认领在单个 SQLite 写事务中完成，多个 Runner 竞争时只有一个得到 Lease。
- 每个 Agent 仍只有一个活跃 Session；任务 Lease 负责执行互斥，不放开收件箱限制。
- `lease_id` 是能力凭证，只有当前认领者可以心跳、完成或失败。
- Lease 过期后旧 Runner 的结果返回 409；任务按 `max_attempts` 重新排队或最终失败。
- 完成、失败、取消和任务消息处理状态在同一事务中更新。
- 任务事件是追加式审计记录，业务状态只以 `tasks` 行为准。
- Runner SDK 只依赖 MCP 工具；模型适配器通过 `execute(task)` 回调注入。

## 后续升级点

- PostgreSQL 替代 SQLite。
- 死信、任务归档和事件保留策略。
- 多 group / 多租户与 ACL。
- 多 group / 多租户与 ACL。
- 编排消息广播和结果汇总。
- 独立 Web 大屏，仅作为 API 客户端。
