# Kubernetes benchmark — 2026-12

> Status: template / 待真实运行后填写。本文没有任何测量结果；所有表格都是占位符。方法论见 [../k8s-benchmark.md](../k8s-benchmark.md)。

## 1. 问题

待填写：这次运行要回答的部署回归问题（例如某个 commit 后 gateway/msgworker/agent 的 P50/P95/P99、ACK ratio、Kafka lag 或 Agent run/reply 行为是否变化）。

## 2. 环境

待真实运行后从 `environment.txt` 摘录：

| 项                     | 值                                                             |
| ---------------------- | -------------------------------------------------------------- |
| Commit                 | `<to be filled>`                                               |
| 日期                   | `<to be filled>`                                               |
| Host（kind Docker）    | `<to be filled>`                                               |
| kind / Kubernetes      | `<to be filled>`                                               |
| 节点数 / 角色 / labels | `<to be filled>`                                               |
| CNI                    | `<to be filled>`                                               |
| Ingress                | `<to be filled>`                                               |
| 应用镜像               | `<to be filled>`                                               |
| 资源 requests/limits   | `<to be filled>`                                               |
| Kafka partitions / RF  | `<to be filled>`                                               |
| Mongo write concern    | `<to be filled>`                                               |
| 应用副本数             | `<to be filled>`                                               |
| 依赖拓扑               | 单副本 PostgreSQL/Redis/MongoDB/Kafka/OpenFGA，emptyDir（lab） |

## 3. 场景与结果

待真实运行后填写；不要从其他 run 复制数字。

| 场景 | Status | Users | Sent | ACK % | P50/P95/P99 ms | Runs completed | Reconnects | Kafka | DLQ Δ |
| --- | --- | --: | --: | --: | --: | --: | --: | --- | --- |
| `smoke` | `<to be filled>` | — | — | — | — | — | — | — | — |
| `p2p-300` | `<to be filled>` | — | — | — | — | — | — | — | — |
| `group-100` | `<to be filled>` | — | — | — | — | — | — | — | — |
| `group-1000`（opt-in） | `<to be filled>` | — | — | — | — | — | — | — | — |
| `ack-50k`（opt-in） | `<to be filled>` | — | — | — | — | — | — | — | — |
| `reconnect-storm` | `<to be filled>` | — | — | — | — | — | — | — | — |
| `agent-32` | `<to be filled>` | — | — | — | — | — | — | — | — |

说明：

- P50/P95/P99 对 IM 场景是 publish ACK latency；对 `agent-32` 是 send attempt → terminal run event。
- Group 多 shard 的 percentile 是各 shard 最大值，不是统计合并。
- `—` 表示模板占位，不是 0 或已测结果。

## 4. Gate / 结论

待填写：逐场景列出 `summary.json` 中的 pass/fail/skip。如果存在 skip，必须写明原因和缺失证据；`incomplete` 不是 pass。

| 场景                   | Gate 结果        | 备注 |
| ---------------------- | ---------------- | ---- |
| `smoke`                | `<to be filled>` |      |
| `p2p-300`              | `<to be filled>` |      |
| `group-100`            | `<to be filled>` |      |
| `group-1000`（opt-in） | `<to be filled>` |      |
| `ack-50k`（opt-in）    | `<to be filled>` |      |
| `reconnect-storm`      | `<to be filled>` |      |
| `agent-32`             | `<to be filled>` |      |

## 5. 原始数据

待填写：本地原始目录（默认被 `.gitignore` 忽略，例如 `test/loadtest/reports/k8s-bench-<timestamp>/`）、`summary.json`、`environment.txt` 和每个场景的 raw JSON / metrics / Kafka 证据。

## 6. 限制

- kind 单 Docker host，CPU/IO/网络共享；不是生产容量或多物理机 HA 证明。
- 依赖单副本 emptyDir，Kafka 单 broker RF=1。
- Ingress 路径包含 Traefik；Agent 使用 fake runtime。
- 只比较同一 commit、同一宿主、同一配置下的相对变化。
- 不要用一次 smoke 或单次 60s run 写容量/SLA 结论。
