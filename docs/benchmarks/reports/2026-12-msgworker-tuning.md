# Msgworker CPU sweep — 2026-12-06

> Status: report。代码 commit `3da6c6e`（完整 hash `3da6c6eec18074593f035ee00b3e7e5c7b8ffde1`）；2026-12-06 在 `nonoka-ha` kind 多节点 lab 上运行。Host: 12 vCPU / 15 GiB，单 Docker host。**这是同一宿主、同一 commit 上的相对调优探针，不是生产容量或 SLA 结论。**

## 1. 问题

在固定的 `group-100`、0.5 msg/s/user 场景下，提高 msgworker 的 CPU request/limit 是否能降低 ACK P95/P99、减少节流或提高实际 delivered throughput？如果只是 limit 变大而实际 cores 不变，就没有理由修改 chart 默认值或 lab CPU 配置。

## 2. 环境

| 项 | 值 |
| --- | --- |
| 日期 | 2026-12-06 |
| Commit | `3da6c6e`（完整 hash 同上；run 开始时工作树干净） |
| 宿主 | 12 vCPU / 15 GiB RAM，单 Docker host；kind 节点共享 CPU/IO/网络 |
| kind / Kubernetes | kind v0.33.0；Kubernetes v1.37.0 |
| 集群 | `nonoka-ha`：1 control-plane + 3 workers；Calico；Traefik |
| 固定场景 | `group-100`，100 users，`RATE=0.5` msg/s/user，60s measured，10s warmup，15s cooldown，1 shard，`BENCH_MODE=sustainable` |
| 执行条件 | `BUILD=0`、`SKIP_SETUP=1`（复用上一轮 bench 的 token/group state）、HPA frozen；每 variant 用 `helm upgrade --reuse-values` 修改活 release，wait rollout 后运行 |
| 资源证据 | cAdvisor `resources.json`；每 variant 的 `resource_status=pass` |
| Helm 恢复 | sweep 结束后 release 恢复到 sweep 前的 revision 1（exit/interrupt 时也会 rollback） |
| 负载生成器 | 宿主机 `bin/loadtest`，不占 Pod 资源 |

原始环境：本地 `test/loadtest/reports/k8s-bench-sweep-20261206-170608/baseline/environment.txt`（不随仓库提交）。

## 3. Variant 与结果

所有 variant 都保持 `consumer_workers=16`、`group_batch_size=16`、`group_fanout_lanes=4`，只改变 msgworker CPU request/limit；每个 variant 都是 3,000 / 3,000 sent/expected。

| Variant | CPU req / limit | Workers | Batch | Lanes | Status | Sent / Expected | Deficit | P50 / P95 / P99 | Kafka | MW max util | MW throttle | MW actual cores / limit |
| --- | --- | --: | --: | --: | --- | --: | --: | --- | --- | --: | --: | --: |
| `baseline` | 200m / 500m | 16 | 16 | 4 | pass | 3,000 / 3,000 | 0% | 15.156 / 21.822 / 30.732 ms | Stable/0 | 38.534% | 0% | 0.30884 / 1.5 |
| `cpu1` | 500m / 1 | 16 | 16 | 4 | pass | 3,000 / 3,000 | 0% | 15.543 / 23.585 / 49.409 ms | Stable/0 | 17.601% | 0% | 0.295744 / 3 |
| `cpu2` | 1 / 2 | 16 | 16 | 4 | pass | 3,000 / 3,000 | 0% | 15.116 / 21.648 / 35.792 ms | Stable/0 | 9.598% | 0% | 0.335589 / 6 |

三个 variant 都是 `bench_exit=0`、`deficit_pct=0`、Kafka `Stable/0`、msgworker throttle 0%，`resource_status=pass`。`MW max util` 是单 Pod 相对自身 limit 的最大值；`MW actual cores` 是 3 个 msgworker Pod 的 cgroup delta 之和。

## 4. 结论

**默认值保持不变。** baseline 的 P99 最低（30.732 ms）；`cpu2` 的 P95 略低（21.648 vs 21.822 ms，差 0.174 ms），但 P99 更高（35.792 vs 30.732 ms）；`cpu1` 的 P95/P99 都高于 baseline。这个差异不足以证明提高 CPU 配额有清晰、可重复的收益。

实际 cores 没有随 limit 成比例增加：baseline 0.30884、`cpu1` 0.295744、`cpu2` 0.335589，远低于对应的 1.5 / 3 / 6 core 总 limit；baseline 在 1.5-core 总 limit 下最高单 Pod 只用到 38.534%，且 throttle 0%。也就是说，在这个 lab 和 0.5 msg/s/user 的 `group-100` 场景里，msgworker 没有被 CPU limit 约束。

因此 chart 和 lab 的 msgworker CPU 默认值（200m / 500m）以及 16/16/4 的并发配置都不改。单次 sweep 不能作为生产容量变更依据；如果要在更高 rate、更大群或更多 shard 下调整默认值，需要更多重复 run 和更接近目标负载的证据。

## 5. 限制

- 每个 variant 只有一次 60s measured run，没有重复；P95/P99 差异可能包含宿主负载、Kafka/MongoDB/PostgreSQL 和 load generator 抖动。
- kind 是单 Docker host，依赖是单副本 emptyDir（Kafka 单 broker、RF=1）；结果不证明 multi-AZ、生产网络或依赖 HA。
- sweep 只跑了 `group-100`、0.5 msg/s/user；不能外推到 `p2p-300`、`group-1000`、`ack-50k` 或更高连接数。
- HPA 被冻结，结果不包含 autoscaling 行为；Helm 变更只作用于活 release，结束后已恢复到 revision 1。
- 这是相对调优探针，不是生产容量、SLA 或成本结论。

## 6. 复现

前置条件：`make k8s-up` 已创建 lab，且已经有一次 `make k8s-bench` 生成可复用的 token/group state。

```bash
make k8s-bench-sweep ARGS="DRY_RUN=0 SWEEP_VARIANTS=baseline:200m:500m:16:16:4,cpu1:500m:1:16:16:4,cpu2:1:2:16:16:4 SCENARIO=group-100 BENCH_MODE=sustainable USERS=100 RATE=0.5 DURATION=60s WARMUP=10s COOLDOWN=15s SHARDS=1"
```

脚本默认 `DRY_RUN=1`；只有显式 `DRY_RUN=0` 才会修改 Helm release。结束后检查 `test/loadtest/reports/k8s-bench-sweep-<ts>/sweep.json`、`sweep.csv` 和 `summary.md`，并确认 Helm 已 rollback。

## 7. 原始数据

原始 run 位于本机 `test/loadtest/reports/k8s-bench-sweep-20261206-170608/`，包含 `sweep.json`、`sweep.csv`、`summary.md`、`results.ndjson` 和三个 variant 目录（每个都含 `resources.json`、metrics、Kafka 和 kubectl top 快照）。该目录是本地证据，不随仓库提交，也不在本文中作为 Markdown 链接。
