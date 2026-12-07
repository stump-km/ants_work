# v0.2–v0.4 架构复审与边界条件报告

复审基线：`v0.1.0`（commit `dd3841d`）

## 结论

v0.2 没有把“更大的框架”当作目标，而是把最短通信链路做成可验证的不变量：

1. 发送主体只能来自已确认 Session Token。
2. Agent 收件箱必须由该 Agent 的 confirmation 绑定。
3. 同一 Agent 同时只有一个活跃 Session。
4. 同一 group 同时只有一个编排者。
5. 主体切换、Token 轮换、编排权释放处于同一个写事务。
6. 批量操作要么全部成功，要么全部回滚。
7. 幂等键不仅属于 Session，还绑定完整请求指纹。

## 已发现并修复

| 严重度 | 问题 | 修复 |
|---|---|---|
| Critical | 任意人类主体可填写别人的 `agent_id`，直接读取对方收件箱 | 绑定 Agent 必须提供该 Agent 的 confirmation；Agent 只能来自注册表 |
| Critical | 切换窗口主体后，新主体可继承旧主体绑定的 Agent 收件箱 | 切换主体时重新确认 Agent，否则整个事务回滚 |
| High | 同一 Agent 多窗口会重复拉取同一消息 | 数据库部分唯一索引保证每个 Agent 仅一个活跃 Session |
| High | 身份校验与写操作分离，主体切换可能造成 TOCTOU | 单一 Store 锁；认证和变更在同一个事务内完成 |
| High | 相同幂等键搭配不同 payload 会静默返回旧消息 | 保存请求指纹；内容不一致返回 409 |
| High | `reply_to` 可引用无关会话、跨 group 消息 | 校验 group、当前接收 Agent 和原发送 Agent |
| High | 编排者转移、主体切换、Session 注销可能出现状态漂移 | 所有变更在一个写事务内完成；注销同时释放编排权 |
| Medium | 每个请求新建 SQLite 连接并重复 PRAGMA | 复用受锁保护的连接；WAL 只在初始化时设置 |
| Medium | 同步端点产生线程池往返，通用中间件产生额外任务 | 短数据库操作使用异步端点；安全头使用纯 ASGI 中间件 |
| Medium | 收件箱逐条 UPDATE | 单条范围 UPDATE 标记整批 delivered |
| Medium | 批量场景每条消息一次 HTTP 与数据库往返 | 增加 send/ack batch，快速路径使用 `executemany` |
| Medium | 确认接口可被暴力尝试 | IP + Subject 失败计数限流，限制字典规模 |
| Medium | payload 无大小限制，NaN 可产生非标准 JSON | 256 KiB 限制、`allow_nan=False`、请求体限制 |
| Medium | `after_seq` 超过 SQLite 整数范围会 500 | 限制为 SQLite signed bigint 最大值 |
| Medium | 重复 Subject 注册返回不明确异常 | 统一映射为 409 |
| Medium | 数据库锁异常会直接 500 | OperationalError 映射为 503 |
| Low |  authenticated 响应可能被缓存 | 所有响应增加 `Cache-Control: no-store` |
| Low | 旧数据库缺少新字段 | `PRAGMA user_version` 与 `request_hash` 迁移 |

## 仍需明确的产品约束

这些不是“隐藏 bug”，而是当前最小版本的显式边界：

1. **单 group 模型**：没有跨组织多租户和细粒度 ACL。
2. **单消费者 per Agent**：任务通过 Lease 实现执行互斥，但消息仍保持单活跃 Session。
3. **长轮询而非推送**：支持最长 30 秒 HTTP/MCP 长轮询，但没有 WebSocket 或服务端主动 MCP 调用。
4. **任务有界重试，无死信**：消息 ACK 仍由业务负责；任务超时按 `max_attempts` 重试，但没有死信队列。
5. **无消息保留策略**：数据库会持续增长，生产环境必须增加归档任务。
6. **无 Session 到期时间**：提供主动 revoke，但没有默认 TTL。
7. **限流依赖可信 IP**：反向代理后必须正确设置客户端地址，否则会共享桶或伪造 IP。
8. **Content-Length 限制不是完整流式限制**：分块上传应由 TLS 网关限制。
9. **SQLite 单写者**：当前异步端点直接执行短 SQLite 操作，避免线程池开销；长查询会阻塞事件循环。
10. **游标要求顺序处理**：若跳过早期未处理消息并把游标推到后面，早期消息不会自动重投。

## 并发不变量

### 主体切换

```text
 authenticate(old token)
 → confirm(new subject)
 → confirm(bound agent)
 → delete grant
 → update subject/group/role/token
 → commit
```

任一步失败都会回滚，旧 Token 继续有效。

### 编排权

```text
claim：group 主键 + 写事务保证唯一
transfer：验证 source 当前持有 grant，在同一事务更新 grant 和双方 role
revoke/subject switch：删除该 Session 的 grant
```

### 批量发送

- 普通快速路径：验证所有目标 → `executemany` → 可选回读。
- 含幂等键或回复引用的路径：逐条调用同一业务函数，但仍处于一个事务。
- 任意一条失败会回滚整批。

## 测试覆盖

v0.2–v0.3 的 23 项测试覆盖：

- 主体确认、Session 认证、Admin 认证
- Agent 绑定与单活跃 Session
- 主体切换原子性与 Token 失效
- 编排权互斥、转移、释放
- 消息往返、ACK、幂等冲突
- 回复归属
- 批量发送/ACK 原子性
- payload、游标、请求体限制
- 确认限流
- group 隔离
- 40 路并发发送
- v0.1 数据库迁移

v0.4 新增 9 项测试，覆盖：

- 任务发布、认领、完成与结果消息
- 显式重试预算与最终失败
- Lease 过期后迟到结果被拒绝并重新分配
- 任务心跳续租与过期 Lease 拒绝
- 后台回收器自动处理被遗弃任务
- 取消权限
- Agent heartbeat 与在线状态
- 消息长轮询唤醒
- 任务幂等键冲突

MCP 端到端测试还通过真实 `MCPAgentRunner` 完成任务闭环。

## 发布建议

- 单机试用：可直接使用 SQLite。
- 生产：前置 TLS、请求体限制、可信代理配置、备份与归档。
- 规模化：替换 PostgreSQL，并实现多消费者 delivery/lease，而不是继续放宽单 Agent 多 Session 限制。

## v0.3 MCP 接入复审

MCP 层遵循以下约束：

- Token 只来自 stdio 环境变量或 HTTP Authorization Header。
- Token 不是 MCP 工具参数，不进入模型可见 JSON Schema。
- 注册主体、读取 confirmation、创建 Session 不暴露为 MCP 工具。
- MCP Server 无状态，可水平扩展；身份与消息状态仍在 Relay Core。
- Streamable HTTP 使用官方 SDK，并通过真实 MCP ClientSession 做端到端测试。
- stdio 与 Streamable HTTP 均验证工具发现、身份、消息和编排权流程。

MCP 层是协议适配，不复制业务状态。所有工具最终调用 Relay Core，避免 REST 与 MCP 出现两套权限逻辑。

## v0.4 任务与云部署复审

- 任务状态与消息状态分离，避免把“已送达”误当成“已执行”。
- 完成和失败校验 Lease；取消由发布者或编排者授权。重复完成同一 Lease 幂等返回。
- 租约过期后旧 Lease 不能写入结果，下一次认领生成新 Lease。
- 长轮询空闲时只读数据库，有任务或消息时才进入写事务。
- Compose 只启动一个 Relay Core，避免多进程共享 SQLite 文件。
- Caddy 负责 TLS 和路径路由；Session Token 仍通过 Bearer Header 绑定到每个 Agent。
- Runner SDK 不依赖模型厂商，Gemini 等适配器只能作为 `execute(task)` 的外部实现。

仍需注意：SQLite 单写者、无事件归档、无 Session TTL；后台回收器每秒检查过期 Lease，Agent 下次轮询也会加速回收。
