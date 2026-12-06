# Kubernetes 部署回归压测 v2 — 2026-12

> Status: report。代码 commit `ed7a67a`；2026-12-06 在 `nonoka-ha` kind 多节点 lab 上运行。Host: 12 vCPU / 15 GiB，单 Docker host。**这是部署回归和 HA 行为证据，不是生产容量、SLA 或 multi-AZ 结论。**

## 1. 问题

这一轮要回答的是：

1. 新的 `sustainable` 默认档位能否在参考 lab 上真正跑满 offered load，而不是只对“已发送消息”给出 100% ACK；
2. 打开 SDK pipeline 后，P2P 的发送端是否还会退化成 closed-loop；
3. 在冻结 HPA、固定副本的前提下，100 人群 fan-out、reconnect storm 和 fake Agent run 是否能稳定通过 Kafka lag、DLQ、Mongo/PostgreSQL 和重复回复门禁；
4. 旧报告里的 `p2p-300` 78.2% deficit 是否已被正确的 gate 挡住。

## 2. 环境

| 项 | 值 |
| --- | --- |
| 日期 | 2026-12-06 |
| Commit | `ed7a67a`（benchmark gate/HPA freeze 所在提交） |
| 宿主 | 12 vCPU / 15 GiB，单 Docker host；kind 节点共享 CPU/IO/网络 |
| kind / Kubernetes | kind v0.33.0；Kubernetes v1.37.0 |
| 集群 | `nonoka-ha`：1 control-plane + 3 workers；Calico |
| Ingress | Traefik，NodePort 30080 → 宿主 18000 |
| 应用副本 | gateway 2、msgworker 3、agent-worker 2、bot-worker 2 |
| HPA | benchmark 开始时冻结 gateway/msgworker 到当前副本；结束后恢复原值 |
| 依赖 | 单副本 PostgreSQL 15、Redis 7、MongoDB 7（single-node `rs0`，majority）、Kafka 3.8.1（KRaft，单 broker，12 partitions，RF=1）、OpenFGA v1.8.0；emptyDir |
| 负载生成器 | 宿主机 `bin/loadtest` / `bin/agent-load`，不占 Pod 资源 |
| 模式 | `BENCH_MODE=sustainable`；默认 `MAX_SENT_DEFICIT_PCT=5`，reconnect-storm 25% |
| Agent | fake runtime，2 s delay；`AGENT_FAILURES_MAX=1`（吸收一次瞬时发送错误，避免把环境抖动当功能失败） |

原始环境：`test/loadtest/reports/k8s-bench-20261206-124628/environment.txt`（本地证据，不随仓库提交）。

## 3. 场景与结果

默认 sustainable 集合：`smoke,p2p-100,group-100,reconnect-storm,agent-32`。

| 场景 | 配置 | Sent / Expected | ACK | 延迟 P50 / P95 / P99 | Kafka / DLQ |
| --- | --- | --: | --: | --- | --- |
| `smoke` | 20 users × 0.5 msg/s，20s | 200 / 200 | 100% | 11.5 / 12.1 / 13.3 ms | Stable/0；0/0 |
| `p2p-100` | 100 users × 1 msg/s，60s，SDK pipeline/32 | 6,000 / 6,000 | 100% | 25.9 / 35.8 / 89.1 ms | Stable/0；0/0 |
| `group-100` | 100 users × 0.25 msg/s，60s | 1,500 / 1,500 | 100% | 12.2 / 13.8 / 16.1 ms | Stable/0；0/0 |
| `reconnect-storm` | 100 users × 1 msg/s，每 10s 强制 10 人重连 | 6,000 / 6,000 | 100% | 25.8 / 109.6 / 286.4 ms | Stable/0；0/0 |
| `agent-32` | 32 users × 0.1 msg/s，fake runtime 2s | 192 runs，192 completed | 100% | 2,198.8 / 2,291.8 / 2,318.6 ms | IM + agent 都 Stable/0；0/0 |

补充：

- `p2p-100` 的 6,000 条全部 ACK，`sent_deficit_pct=0`；SDK 报告记录 `sdk_pipeline=true`、`sdk_inflight=32`。
- `group-100` fan-out 150,000 次逻辑 push；客户端 push P99 35.2 ms，receipt P99 46.5 ms。
- `reconnect-storm` 观察到 77 次自动重连；ACK 仍为 100%，deficit 0。
- `agent-32` 全部 192 个 run 完成，`timed_out=0`，重复回复 0；2.2 s 端到端延迟主要来自 2 s fake runtime delay。`pending_at_end=7` 是 agent-load 的瞬态观测，数据库队列门禁要求最终 idle。
- 所有场景 Kafka consumer group 为 `Stable/lag 0`；DLQ end-offset delta 为 0；gateway/msgworker `/metrics` 与 `kubectl top` 证据完整。

## 4. Gate / 关键行为

| Gate                             | 结果                                                       |
| -------------------------------- | ---------------------------------------------------------- |
| `offered_load_delivered`         | 全部通过；`p2p-100` 和 `group-100` 都是 0% deficit         |
| `publish_ack_ratio`              | 全部 100%（阈值 99%）                                      |
| IM `client_failures`             | 全部 0                                                     |
| `kafka_im_group_stable_lag_zero` | 全部通过                                                   |
| `dlq_unchanged`                  | 全部通过                                                   |
| `agent_terminal_accounting`      | 192 completed + 0 failed + 0 cancelled + 0 timed_out = 192 |
| `agent_no_duplicate_replies`     | 0                                                          |
| HPA frozen                       | gateway 2、msgworker 3；结束后恢复 min/max                 |

这轮同时确认了旧报告的关键问题：`p2p-300` 当时只发送 3,922/18,000（78.2% deficit）却标记 PASS。现在：

- `p2p-300` 是 **stress-only**，必须显式 `BENCH_MODE=stress`；
- sustainable 模式使用 `p2p-100` 作为默认；
- 任何 deficit 超过阈值的 run 在 sustainable 模式为 `fail`，在 stress 模式为 `saturated`（exit 2），不会被写成 pass。

## 5. 限制

- kind 单 Docker host；所有节点、依赖、Ingress 和负载生成器共享 CPU/IO/网络，P99 会随宿主负载波动。
- 依赖仍是单副本 emptyDir；Kafka RF=1；没有 broker failover、multi-AZ、持久化或磁盘故障证明。
- HPA 在 benchmark 中默认冻结；HPA 控制器行为由独立的 `make k8s-drill-hpa` 验证，不能把本报告当成 autoscaling 证据。
- Agent 使用 fake runtime；2.2 s 不是 LLM/provider 延迟，也不是 token/成本 benchmark。
- 本报告不复用旧报告的 `p2p-300` 数字；旧报告保留为历史证据，见 `2026-12-k8s-benchmark.md`。

## 6. 复现

```bash
make k8s-up
make k8s-bench
# 如果已经有新鲜 token/agent state：
make k8s-bench ARGS="SKIP_SETUP=1"
# 压力探针（不计作 sustainable）：
make k8s-bench ARGS="BENCH_MODE=stress SCENARIOS=p2p-300"
```

原始 run 为本地证据，不随仓库提交；curated 结果见本文。当时的目录为 `test/loadtest/reports/k8s-bench-20261206-124628/`。
