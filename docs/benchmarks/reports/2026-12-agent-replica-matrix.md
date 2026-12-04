# Agent replica matrix — 2026-12-03

> Status: report。这是一次性快照，不代表当前代码的容量。how-to 见 [../agent-loadtest.md](../agent-loadtest.md)。

## 1. 环境

- 12 vCPU 宿主，scale stack。
- `AGENT_FAKE_RUNTIME=1`，`AGENT_FAKE_RUNTIME_DELAY=150ms`。
- 64 `agent-events` partitions。
- 32 users @ 0.5 msg/s（16 offered/s），30s measured window。
- 每用户一个 Agent（`HOT_AGENTS=0`），避免单 Agent daily-run quota 限制 replica 比较。
- 8-replica 行强制重建所有 agent-worker，scale Postgres `POSTGRES_MAX_CONNECTIONS=800`；否则 direct pool 预算会超过默认 500。

Raw report：[`test/loadtest/reports/agent-matrix-20261203-060930/summary.md`](../../../test/loadtest/reports/agent-matrix-20261203-060930/summary.md)。

## 2. 结果

| replicas | sent | completed | timed out | throughput/s | send p50/p95 ms | e2e p50/p95/p99 ms |
| -------: | ---: | --------: | --------: | -----------: | --------------: | -----------------: |
|        2 |  480 |       480 |         0 |        16.00 |      41.6/138.8 |  370.0/785.6/925.6 |
|        4 |  480 |       480 |         0 |        16.00 |      36.2/139.5 |  370.3/575.3/873.2 |
|        8 |  480 |       480 |         0 |        15.87 |      48.8/166.6 |  352.9/579.6/682.1 |

所有行都通过 pre/post Kafka-lag 和 `agent_runs` drain gate，queue 为空；metric delta 没有负 counter（只有 gauge/timestamp series 向下）。8-replica 行的 e2e tail 更低，但差异在 run-to-run host noise 范围内。

## 3. 结论

- 2 个 replica 已经能跟上 16 offered/s，所以 2/4/8 在 throughput 上是平的；这不是 saturation curve。
- 要测 scaling capacity，提高 `USERS` 或 `RATE`，直到 post-window queue/lag gate 开始失败；只比较同一次 run 的行。
- e2e 延迟包含 IM dispatch：`im-messages` 消费、Mongo `agent_event_outbox` relay、`agent-events` consumer。只加 agent-worker replica 不能修复上游 IM dispatch 瓶颈。
- 更早的 2026-12-02 2/4/8 matrix 只抓 post-window `/metrics`，没有等 `agent_runs` drain / lag 0，数字混入了上一行的 backlog，已删除，不再引用。

## 4. 复现

```bash
./scripts/agent-replica-matrix.sh

# 更大矩阵；每用户一个 agent，两个 partition 数
REPLICAS="2 4 8 16" PARTITIONS="64 128" USERS=64 RATE=1 DURATION=60s \
  ./scripts/agent-replica-matrix.sh
```

`REQUIRE_LAG_ZERO=1` / `REQUIRE_QUEUE_IDLE=1` 是默认值；gate timeout 会让 matrix 失败，而不是静默测量 backlog。完整 flags 和输出文件见 [../agent-loadtest.md](../agent-loadtest.md)。

## 5. 限制

- fake runtime 不是模型 benchmark；数字不代表 provider latency/token throughput/cost。
- 单宿主、共享 CPU、单 generator 进程；高用户数时生成器可能先饱和。
- Terminal event 只走 live WebSocket；丢失计 timeout，不从 replay 恢复。
