# 性能基准

## 方法

- Python 3.13，Linux 工作区，回环 HTTP。
- 真实 Uvicorn + FastAPI + HTTPX，不使用 mock。
- SQLite WAL，`synchronous=NORMAL`。
- 3 次运行取中位数。
- 单条链路：send → inbox → ack，记为 3 次操作。
- 批量链路：1000 条 send_batch（compact）→ inbox（1000）→ ack_batch（1000）。
- v0.1 基线在相同时间、相同机器上从 `v0.1.0` tag 重测。

## 结果

| 指标 | v0.1 | v0.2 | 变化 |
|---|---:|---:|---:|
| 单条链路 ops/s | 558.9 | 1494.7 | **2.67×** |
| 单条端到端消息/s | 186.3 | 498.2 | **2.67×** |
| 批量端到端消息/s | 不适用 | 25,398.3 | 对比 v0.1 单条约 **136×** |

v0.2 单次批量运行范围：21,874–28,609 消息/s。结果受机器负载、SQLite 文件增长和 HTTP 客户端开销影响。

## 诚实说明

本基准测的是 Relay Core 的 REST/数据库链路，不包含 v0.3 MCP 协议层。MCP 增加工具发现、协议封装和客户端往返，端到端延迟应单独测量。

- **没有实现单条 API 100×**。回环 HTTP、JSON 校验和持久化提交存在物理成本。
- **100× 只在批量工作负载实现**：1000 条一批，减少 HTTP、认证、事务和 JSON 响应开销。
- `compact: true` 避免批量发送返回完整消息体；收件箱仍返回完整 payload。
- 不能把批量数字直接当作所有业务的单请求延迟提升。

## 复现

```bash
pip install -e '.[test]'
python benchmarks/benchmark.py \
  --messages 300 \
  --batch-messages 10000 \
  --runs 3 \
  --output benchmark-result.json
```

v0.1 对比可先 checkout `v0.1.0`，使用相同的单条 send/inbox/ack 循环。
