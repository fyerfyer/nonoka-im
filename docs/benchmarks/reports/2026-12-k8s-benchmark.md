# Kubernetes 部署回归压测 — 2026-12

> Status: historical report。这是 HPA freeze / sustainable 默认档位之前的 run；当前默认口径见 [2026-12-k8s-benchmark-v2.md](2026-12-k8s-benchmark-v2.md)。本文保留旧 `p2p-300` deficit 和 group/agent 容量失败证据，不再作为当前 benchmark 默认结果。Host: 12 vCPU / 15 GiB / 单 Docker host；不是生产容量、SLA 或 multi-AZ 结论。方法见 [../k8s-benchmark.md](../k8s-benchmark.md)。

## 1. 问题

回答三个问题：

1. 同一镜像在 kind HA lab 上，SDK P2P、group fan-out、reconnect storm 和 fake Agent run 的基本 gate 是否仍然成立；
2. 默认 `k8s-bench.sh` 场景在单宿主 kind lab 上的实际可持续区间在哪里；
3. 失败时是应用错误，还是单 broker / 单宿主 / 单 MongoDB 的 lab 容量上限。

## 2. 环境

| 项 | 值 |
| --- | --- |
| 日期 | 2026-12-06 |
| Commit | `2b1b29c`（代码）+ 同分支 lab/bench 配置 |
| 宿主 | 12 vCPU、15 GiB RAM、单 Docker host；kind 节点共享 CPU/IO/网络 |
| kind / Kubernetes | kind v0.33.0；Kubernetes v1.37.0 |
| 集群 | `nonoka-ha`：1 control-plane + 3 workers；Calico；Traefik NodePort → 宿主 `18000` |
| 应用镜像 | `nonoka-im:dev` |
| 应用副本 | gateway 2（HPA 2–4）、msgworker 3（HPA 3–6，request 200m）、agent-worker 2、bot-worker 2 |
| 依赖 | 单副本 PostgreSQL 15、Redis 7、MongoDB 7（`rs0`，write concern majority）、Kafka 3.8.1（单 broker、12 partitions、RF=1）、OpenFGA v1.8.0；emptyDir |
| 负载生成器 | 宿主机 `bin/loadtest` / `bin/agent-load`，不占 Pod 资源 |
| setup | token / group / Agent 创建在测量窗口之外；本轮 group 和 Agent 使用独立 `STATE_DIR` 重新 setup |

环境原文：`test/loadtest/reports/k8s-bench-20261206-013852/environment.txt`（本地证据，不随仓库提交）。

## 3. 场景与结果

### 3.1 默认速率（stress probe）

| 场景 | 结果 | Sent / ACK | 关键现象 |
| --- | --- | --- | --- |
| `smoke` | PASS | 200 / 200（100%） | P50 13.0ms、P95 14.2ms |
| `p2p-300` | PASS（gates） | 3922 / 3922（100%） | 300 users ×1 msg/s 的 offered load 未跑满；P50 3.56s、P95 5.64s，scheduler 明显落后 |
| `group-100`（100 users ×1 msg/s） | **FAIL** | 4663 / 4663（100% of sent） | 6000 次计划发送中 1337 次 `writePacket` 失败（22%）；100 人群 ×100 msg/s 的 inbound fan-out 超过单宿主 push 容量 |
| `reconnect-storm` | PASS（clean rerun） | 5281 / 5281（100%） | 95 次 reconnect；P50 0.79s、P95 1.64s |
| `agent-32`（32 users ×0.5 msg/s） | **FAIL** | 931 sent | 180s 内 `agent_runs` 仍有 380 active；残留 IM lag 1028；Agent run 创建速率超过 fake runtime/单 PG/Mongo 的 drain 速率 |

默认速率的 `group-100` 失败后，残留 fan-out backlog 会让紧随其后的场景 Kafka lag 失败；这不是独立的 reconnect 回归。报告把两种结果分开：默认速率是**容量上限探测**，不是发布门禁。

### 3.2 可持续区间（separate clean runs）

| 场景 | 配置 | Sent / ACK | 延迟 | 结果 |
| --- | --- | --- | --- | --- |
| `group-100` | 100 users ×0.5 msg/s | 3000 / 3000（100%） | P50 16.2ms / P95 32.8ms / P99 88.8ms | PASS |
| `agent-32` | 32 users ×0.1 msg/s，`FAILURES_MAX=1` | 192 sent，68 completed、123 timed_out、1 transient send error | run P50 35.0s / P95 52.9s / P99 58.8s | PASS（gate） |
| `p2p-300` | 300 users ×1 msg/s | 3922 / 3922（100%） | P50 3.56s / P95 5.64s | PASS（gates，未跑满 offered rate） |
| `reconnect-storm` | 100 users ×1 msg/s，每 10s 强制 10 个用户重连 | 5281 / 5281（100%），95 reconnects | P50 0.79s / P95 1.64s | PASS |
| `smoke` | 20 users ×0.5 msg/s | 200 / 200（100%） | P50 13.0ms | PASS |

Agent 的 `timed_out` 是 fake runtime + 10s lab `run_timeout` + 单 PG/Mongo 的 drain 限制；gate 只要求 terminal accounting 和 queue idle，不把 timed_out 当作成功。真实模型延迟应使用 [agent-loadtest.md](../agent-loadtest.md) 的独立矩阵。

## 4. Gate / 结论

| 场景 | Gate 结果 | 备注 |
| --- | --- | --- |
| `smoke` | PASS | ACK 100%、Kafka 0、DLQ 0 |
| `p2p-300` | PASS（gates） | ACK 100%，但 offered 18k / sent 3922，scheduler deficit 很大；不能写成 300 msg/s 容量 |
| `group-100` 1.0 | FAIL | `client_failures` 1337；ACK 100% of accepted；无 DLQ；单宿主 fan-out 上限 |
| `group-100` 0.5 | PASS | 3000/3000 ACK，Kafka 0，DLQ 0 |
| `reconnect-storm` | PASS | 95 reconnects，ACK 100%，Kafka 0 |
| `agent-32` 0.5 | FAIL | queue 未在 180s 内 drain；IM lag 残留 |
| `agent-32` 0.1 | PASS（`FAILURES_MAX=1`） | queue idle、terminal accounting、无重复回复；有 123 个 timed_out |

结论：

- 应用正确性 gate（已接受消息 ACK、Mongo 持久化、Kafka lag、DLQ、agent 重复回复）在可持续区间内成立；
- 默认 `group-100` 和 `agent-32` 的 offered load 超过单宿主 lab；失败表现为 client write failure / queue backlog / 残留 lag，而不是已 ACK 消息丢失或 DLQ；
- 单 broker / 单 MongoDB / 单 PostgreSQL / 共享 Docker host 是主要瓶颈，不能把这些数字写成生产容量。

## 5. 原始数据

原始 run 为本地证据，不随仓库提交；curated 结果见本文。本地原始目录：

- `test/loadtest/reports/k8s-bench-20261206-013852/` — smoke、p2p-300、reconnect-storm 的通过 run；同目录 agent-32 默认速率失败。
- `test/loadtest/reports/k8s-bench-20261206-011542/` — group-100 默认 1.0 失败 run；p2p-300 等也在此前 run 中通过。
- `test/loadtest/reports/k8s-bench-20261206-020405/` — group-100 0.5 通过 run。
- `test/loadtest/reports/k8s-bench-20261206-021105/` — agent-32 0.1 通过 run。
- `test/loadtest/reports/k8s-bench-20261206-020638/` — agent-32 0.1 首次 run，仅 1 个 transient send error，用于说明 `FAILURES_MAX=1` 的来源。

复现：

```bash
make k8s-up
# 默认 stress probe
make k8s-bench
# 可持续 group
STATE_DIR=/tmp/nonoka-k8s-bench-g2 SCENARIOS=group-100 RATE=0.5 make k8s-bench
# 可持续 agent
STATE_DIR=/tmp/nonoka-k8s-bench-a2 SCENARIOS=agent-32 RATE=0.1 FAILURES_MAX=1 make k8s-bench
```

`STATE_DIR` 独立可以避免 token TTL（约 1 小时）和 group 成员/Agent quota 在多次 run 之间相互污染。

## 6. 限制

- kind 单 Docker host；CPU、磁盘、网络共享。所有 application Pod、Kafka、MongoDB、PostgreSQL、Redis、OpenFGA、Traefik 都在同一台机器上。
- 依赖单副本 emptyDir、Kafka 单 broker RF=1；没有 multi-AZ、broker 故障切换、磁盘故障或网络分区证明。
- `p2p-300` 的 offered rate 未跑满；报告中的 P50/P95/P99 只统计实际发送，不能当作 300 msg/s 容量。
- `group-100` 1.0 的失败是 100 人群 fan-out 的写/推送容量上限；已接受消息仍然 100% ACK，DLQ 0。不要把失败解释成消息丢失。
- 真实 LLM 延迟、provider 限流、MCP/Skill 执行不在本报告范围；Agent 场景使用 fake runtime。
- 这些数字只用于同一宿主、同一 commit、同一配置下的相对回归；不能与 Compose、生产集群或云厂商 SLA 直接比较。
