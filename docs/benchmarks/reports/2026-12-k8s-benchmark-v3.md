# Kubernetes 部署回归压测 v3 — 2026-12-06

> Status: report。代码 commit `3da6c6e`；2026-12-06 在 `nonoka-ha` kind 多节点 lab 上运行。Host: 12 vCPU / 15 GiB，单 Docker host。**这是部署回归和 HA 行为证据，不是生产容量、SLA 或 multi-AZ 结论。**

## 1. 问题

这一轮要回答的是：

1. 当前 `sustainable` 默认集合在冻结 HPA 的参考 lab 上是否仍能完整跑满 offered load，并通过 ACK、Kafka lag、DLQ、Agent accounting 和资源证据门禁；
2. `p2p-100`、`group-100@0.25`、`reconnect-storm` 和 fake Agent 路径是否仍然稳定；
3. cAdvisor 证据下 gateway/msgworker 的 CPU 压力和节流是否已经成为限制；
4. 同日的 msgworker CPU sweep 是否值得改变默认配额，结论见 [2026-12-msgworker-tuning.md](2026-12-msgworker-tuning.md)。

## 2. 环境

| 项 | 值 |
| --- | --- |
| 日期 | 2026-12-06 |
| Commit | `3da6c6e`（完整 hash `3da6c6eec18074593f035ee00b3e7e5c7b8ffde1`；run 开始时工作树干净） |
| 宿主 | 12 vCPU / 15 GiB RAM，单 Docker host；kind 节点共享 CPU/IO/网络 |
| kind / Kubernetes | kind v0.33.0；Kubernetes v1.37.0 |
| 集群 | `nonoka-ha`：1 control-plane + 3 workers；context `kind-nonoka-ha`；Calico |
| Ingress | Traefik，NodePort 30080 → 宿主 `18000` |
| 应用副本 | gateway 2、msgworker 3、agent-worker 2、bot-worker 2 |
| HPA | 测量期间冻结 gateway/msgworker 到当前副本；结束后恢复原值 |
| 依赖 | 单副本 PostgreSQL 15、Redis 7、MongoDB 7（single-node `rs0`，majority）、Kafka 3.8.1（KRaft，单 broker，12 partitions，RF=1）、OpenFGA v1.8.0；emptyDir |
| 负载生成器 | 宿主机 `bin/loadtest` / `bin/agent-load`，不占 Pod 资源 |
| 模式 | `BENCH_MODE=sustainable`；默认 `MAX_SENT_DEFICIT_PCT=5`，reconnect-storm 25% |
| Agent | fake runtime，2 s delay；`AGENT_FAILURES_MAX=1` |

原始环境：本地 `test/loadtest/reports/k8s-bench-20261206-165448/environment.txt`（不随仓库提交）。

## 3. 场景与结果

默认 sustainable 集合：`smoke,p2p-100,group-100,reconnect-storm,agent-32`。

| 场景 | 配置 | Sent / Expected | ACK | 延迟 P50 / P95 / P99 | Kafka / DLQ |
| --- | --- | --: | --: | --- | --- |
| `smoke` | 20 users × 0.5 msg/s，20s | 200 / 200 | 100% | 11.964 / 12.558 / 13.577 ms | Stable/0；0/0 |
| `p2p-100` | 100 users × 1 msg/s，60s，SDK pipeline/32 | 6,000 / 6,000 | 100% | 23.258 / 27.329 / 72.147 ms | Stable/0；0/0 |
| `group-100` | 100 users × 0.25 msg/s，60s | 1,500 / 1,500 | 100% | 11.902 / 13.645 / 15.482 ms | Stable/0；0/0 |
| `reconnect-storm` | 100 users × 1 msg/s，每 10s 强制 10 人重连 | 6,000 / 6,000 | 100% | 27.024 / 165.327 / 439.999 ms | Stable/0；0/0 |
| `agent-32` | 32 users × 0.1 msg/s，fake runtime 2s | 192 runs；completed 192 / failed 0 / cancelled 0 / timed_out 0 | — | 2231.810224 / 3052.065436 / 3475.713488 ms | IM + agent 都 Stable/0；0/0 |

补充：

- `p2p-100` 的 6,000 条全部 ACK，`sent_deficit_pct=0`；SDK 报告记录 `sdk_pipeline=true`、`sdk_inflight=32`。
- `group-100` 的 `total_pushed=150000`，receipt ratio 100%；客户端 push P99 36.672 ms，receipt P99 41.688 ms（只覆盖该 shard 自己产生的 `client_msg_id`）。
- `reconnect-storm` 观察到 79 次自动重连；ACK 仍为 100%，deficit 0。
- `agent-32` 全部 192 个 run 完成，重复回复 0；P50/P95/P99 的 2.2–3.5 s 主要来自 2 s fake runtime delay。`pending_at_end=6` 是 agent-load 的瞬态观测，数据库队列门禁要求最终 idle，实际 `agent_queue_idle` 通过。

## 4. Gate / 结论

整体 `status=pass`：没有 fail、skip 或 saturated；所有场景都没有出现需要隐藏的 gate 例外。

| Gate | 结果 |
| --- | --- |
| `offered_load_delivered` | 4/4 IM 场景 pass；`sent == expected`，deficit 0% |
| `publish_ack_ratio` | 4/4 IM 场景 pass；均为 100%（阈值 99%） |
| `client_failures` | IM `send+connect+auth=0`；Agent `send_errors=0`、`connect_errors=0`（上限 1） |
| `reconnects_positive` | `reconnect-storm` 79 > 0 |
| `kafka_im_group_stable_lag_zero` / `kafka_agent_group_stable_lag_zero` | IM 全部 `Stable/0`；`agent-32` 的 IM 和 agent group 都是 `Stable/0` |
| `dlq_unchanged` | 所有场景 `im-messages-dlq` 与 `agent-events-dlq` end-offset delta 都是 0/0 |
| `agent_runs_completed` / `agent_terminal_accounting` | 192 completed；192 = 192 completed + 0 failed + 0 cancelled + 0 timed_out |
| `agent_queue_idle` / `agent_no_duplicate_replies` | active `agent_runs=0`；duplicate message rows 0、inbox rows 0 |
| `component_metrics` / `kubectl_top` | gateway/msgworker（Agent 场景再加 agent-worker）before+after `/metrics` 都存在；`kubectl top pods/nodes` 成功 |
| `resource_evidence` | 5/5 pass；gateway/msgworker（Agent 场景再加 agent-worker）都有 cAdvisor 证据 |

## 5. 资源压力（cAdvisor）

`resources.json` 来自每场景负载前/后的 kubelet cAdvisor 快照；cores 是抓取窗口内的 cgroup delta。msgworker 是 3 个 Pod，CPU limit sum 1.5 cores（3 × 500m）。

| 场景 | Gateway cores/limit | GW 最大 util | GW 最大 throttle | Msgworker cores/limit | MW 最大 util | MW 最大 throttle | MW working set（sum） |
| --- | --: | --: | --: | --: | --: | --: | --: |
| `smoke` | 0.019387 / 1 | 2.028% | 0 | 0.130779 / 1.5 | 11.120% | 0.311% (0.003106) | 174.0 MiB |
| `p2p-100` | 0.188422 / 1 | 19.463% | 0.145% (0.001449) | 0.300911 / 1.5 | 22.043% | 0.126% (0.001263) | 193.8 MiB |
| `group-100` | 0.220042 / 1 | 22.856% | 0.146% (0.001464) | 0.193129 / 1.5 | 22.057% | 0.142% (0.00142) | 174.9 MiB |
| `reconnect-storm` | 0.240056 / 1 | 24.074% | 0 | 0.427705 / 1.5 | 31.049% | 0.117% (0.001174) | 207.6 MiB |
| `agent-32` | 0.032055 / 1 | 3.225% | 0 | 0.181734 / 1.5 | 13.058% | 0 | 207.9 MiB |

msgworker 的节流整体接近 0：短 `smoke` 是 0.311%，有持续负载的场景中最大是 `group-100` 的 0.142%（ratio 0.00142）；`p2p-100` 是 0.126%，`reconnect-storm` 是 0.117%，`agent-32` 是 0。gateway 的最大节流是 `group-100` 的 0.146%，其余场景为 0 或 0.145%。Agent 场景的 agent-worker 也采集到了，最大 util 15.467%，throttle 0。

依赖容器（Kafka、MongoDB、PostgreSQL、Redis、OpenFGA）同样有 cAdvisor 证据；`other` 分组在 `reconnect-storm` 的最大 throttle 是 25.4%，说明依赖侧会争抢 CPU/IO，但 gateway/msgworker 本身几乎没有被 CPU limit 节流。因此这次 run 的 app 路径不是 CPU-throttling-limited；percentile 仍要按单宿主 lab 的相对结果解释。

## 6. 关键行为与解释

- 4 个 IM 场景的 offered load 全部跑满：`sent` 都等于 `expected`，没有 send/connect/auth failure，ACK 比例 100%。
- `reconnect-storm` 的 P95/P99 明显高于普通 P2P（165.327 / 439.999 ms），但这是每 10 秒强制重连 10 个用户时连接重建和重放路径的预期代价；deficit 仍为 0，Kafka 最终 `Stable/0`。
- `agent-32` 的端到端延迟由 fake runtime 的 2 s delay 主导；192 个 run 全部完成，没有 failed/cancelled/timed_out，也没有重复回复。队列门禁在 cooldown 后通过，不能用 `pending_at_end=6` 推断残留 run。
- group fan-out 的 150,000 次逻辑 push 全部由客户端计数覆盖；receipt ratio 100%，说明 100 人群的 notify/receipt 路径没有明显丢失。
- msgworker 最大 util 31.049%、最大 throttle 0.142%，两者都没有接近 CPU limit 的持续压力；同一轮 sweep 也没有显示加 CPU 能带来清晰改善，见 [2026-12-msgworker-tuning.md](2026-12-msgworker-tuning.md)。
- 这次 run 与 [v2](2026-12-k8s-benchmark-v2.md) 是**不同的 run**：宿主负载、commit 和依赖状态都不同，不能把 P99 差异直接写成 improvement/regression，也不构成 like-for-like 回归证明。

## 7. 限制

- kind 是单 Docker host；所有节点、依赖、Ingress 和负载生成器共享 CPU/IO/网络，P99 会随宿主负载波动。单次 60s run 不是容量曲线。
- 依赖仍是单副本 emptyDir；Kafka 单 broker、RF=1；没有 broker failover、multi-AZ、持久化或磁盘故障证明。
- HPA 在 benchmark 中冻结；HPA 控制器行为由独立的 `make k8s-drill-hpa` 验证，不能把本报告当成 autoscaling 证据。
- Ingress 路径包含 Traefik；结果包含 Ingress 开销，不能直接等同于 ClusterIP 或生产 LB。
- Agent 使用 fake runtime；2.2–3.5 s 不是 LLM/provider 延迟，也不是 token throughput 或成本 benchmark。
- 负载生成器只有一台宿主；更高 users/rate 时生成器可能先饱和。本报告没有把 `p2p-300`、`group-1000`、`ack-50k` 等 stress-only 场景混进 sustainable 结论。
- 本报告不是生产容量、SLA 或 multi-AZ 结论；也不替代 v2 的历史数字，两者只作为不同时间点的部署回归快照阅读。

## 8. 复现

```bash
make k8s-up
make k8s-bench
# 如果已经有新鲜的 token/group/agent state：
make k8s-bench ARGS="SKIP_SETUP=1"
make k8s-down
```

## 9. 原始数据

原始 run 位于本机 `test/loadtest/reports/k8s-bench-20261206-165448/`，包含 `environment.txt`、`summary.json`、各场景 `resources.json`，以及 metrics、Kafka、cgroup 和 kubectl top 快照。该目录是本地证据，不随仓库提交，也不在本文中作为 Markdown 链接。
