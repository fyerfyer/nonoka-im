# Benchmark 方法论与报告索引

本文说明 Nonoka IM 的 benchmark 怎么跑、结果放在哪里，以及如何新增报告。它**不复述数字**：结果依赖宿主、容器限制、durability profile 和 commit，必须从对应 report 读取。

## 1. 方法论

1. **先写清问题。** fan-out throughput、ACK latency、Agent run latency、PostgreSQL queue throughput 是不同的测量，不要混在一张表里。
2. **记录环境。** commit、宿主 CPU/内存/磁盘、容器 CPU limit、Kafka partitions/RF、MongoDB topology/write concern、search 开关、gateway/msgworker/agent replica 数。没有这些元数据的结果不可比。
3. **把 setup 移出测量窗口。** `bin/loadtest -setup-only` 和 Agent setup 会做 bcrypt login 和 DB setup；放在窗口内会污染延迟。
4. **warmup → measure → drain。** 使用 warmup、固定测量窗口和足够长的 cooldown，让 Kafka lag 和 receipts 归零。
5. **负载生成器不要占服务预算。** `bin/loadtest` / `cmd/agent-load` 跑在宿主机，不要塞进 gateway/msgworker 容器；给生成器留 CPU。
6. **抓服务端证据。** 保存 `/metrics`、Kafka consumer lag、MongoDB `serverStatus`；调优 run 还要 pprof/cgroup。`PROFILE=1 ./scripts/perf-gates.sh` 会在 Compose 上抓这些；`scripts/k8s-bench.sh` 默认抓 cAdvisor 到 `<scenario>/resources.json`，`PROFILE=1` 时再抓 gateway/msgworker CPU profile。
7. **保留本地原始证据，提交 curated 摘要。** JSON/CSV 和短 `summary.md` 留在运行机器的 `test/loadtest/reports/`，不随仓库提交；把环境、场景、gate 和解释整理成 `docs/benchmarks/reports/` 下的报告。没有底层运行记录的 hand-written 数字不是证据。

多个 load-generator shard 的 latency percentile 不做统计合并：group harness 报告最大 shard p95/p99，作为保守上界。Push counter 是 per client process，只覆盖该进程自己的消息。

## 2. Harness

| 工具 | 用途 |
| --- | --- |
| `test/loadtest`（`bin/loadtest`、`make loadtest`） | 原始协议或 `pkg/sdk` WebSocket 压测；P2P ring、group、token reuse、多进程 group shard。见 [test/loadtest/README.md](../../test/loadtest/README.md)。 |
| `scripts/loadtest-baseline.sh` | 对已运行栈跑标准 P2P/group matrix，写 JSON report。 |
| `scripts/loadtest-group.sh` | 多进程 group run，token setup、可选 Kafka lag gate、aggregate summary。 |
| `scripts/perf-gates.sh` | lean `make demo-perf` 上的 1000 人群 fan-out/ACK gate；输出 `summary.json`/`summary.md` 和 raw snapshots。 |
| `scripts/k8s-bench.sh` | kind HA lab 的部署回归压测（p2p/group/reconnect/agent + 每 Pod metrics/Kafka/DLQ/top + cAdvisor resources；`PROFILE=1` 抓 pprof）；方法见 [k8s-benchmark.md](k8s-benchmark.md)。单宿主 lab，不是生产容量。 |
| `scripts/k8s-bench-sweep.sh` | msgworker CPU/concurrency sweep：默认 dry-run，`DRY_RUN=0` 才改 Helm release，按 variant 跑 group-100 并输出 `sweep.csv`/`summary.md`，退出时 rollback。方法见 [k8s-benchmark.md](k8s-benchmark.md#6-msgworker-cpu--concurrency-sweep)。 |
| `scripts/lib/cgroup_summary.py` | 解析 k8s-bench 的 cAdvisor before/after 快照，生成 per-pod/container `resources.json`/`resources.md`；`scripts/cgroup-summary-test.sh` 用合成 fixture 做 cluster-free 测试。 |
| `cmd/agent-load` + `scripts/agent-replica-matrix.sh` | Agent 端到端延迟，改变 agent-worker replica 数；见 [agent-loadtest.md](agent-loadtest.md)。 |
| `scripts/agent-perf.sh` / `cmd/agent-bench` | Agent queue/claim microbenchmark 和 probe baseline。 |
| `cmd/mongo-bench` | P2P inbox write benchmark（majority writes）。 |
| `scripts/fault-kafka.sh` | 3-broker `kafka-ha.yml` lab 的 Kafka broker fault drill。 |
| `scripts/db-budget.sh`（`make db-budget`） | 连接预算计算器，不是吞吐 benchmark。 |

服务端栈和 load generator 要来自同一个 commit。跑之前用 `make loadtest`（或 `go build ./test/loadtest`）构建生成器。

Kubernetes 回归用 `make k8s-up` + `make k8s-bench`。它复用同一镜像和资源 limit，对比 Compose/K8s 的部署开销；kind 是单 Docker host，结果只能写成部署回归和 HA 行为证据，不能写成生产容量。调 msgworker CPU/并发配置时用 `scripts/k8s-bench-sweep.sh`（默认 dry-run），先看资源压力和相对 percentile，再决定是否改默认值。

## 3. 报告索引

| 报告 | 范围 / 状态 |
| --- | --- |
| [reports/2026-11-im-baseline.md](reports/2026-11-im-baseline.md) | 单 12 vCPU 宿主上的 P2P/group baseline；同时记录 non-durable lab profile 和 majority/`acks=all` cluster profile。适合看相对变化和瓶颈位置，不是生产容量。 |
| [reports/2026-12-perf-gates.md](reports/2026-12-perf-gates.md) | 2026-12 的 `ack-50k`/`ack-100k` gate、post-hardening smoke、revalidation 和 cgroup 信息。 |
| [reports/2026-12-agent-replica-matrix.md](reports/2026-12-agent-replica-matrix.md) | 干净的 2/4/8 agent-worker replica matrix；pre/post lag、queue-drain gate、counter-only delta、64 partitions。32 users @0.5 msg/s（16 offered/s）低于饱和，适合看延迟/隔离，不是容量上限。 |
| [reports/2026-12-k8s-fault-drills.md](reports/2026-12-k8s-fault-drills.md) | kind 单节点 app-HA lab 的 gateway/msgworker Pod kill drill；ACK、Mongo 持久化、Kafka lag/DLQ 和浏览器重连证据，不是生产 HA 容量结论。 |
| [reports/2026-12-k8s-ha-drills.md](reports/2026-12-k8s-ha-drills.md) | 1 CP + 3 workers kind lab 的 PDB/drain/rollout/HPA/Ingress/NetworkPolicy/Agent 演练；应用层 HA 行为，不是生产容量。 |
| [reports/2026-12-k8s-benchmark.md](reports/2026-12-k8s-benchmark.md) | 历史 K8s 回归 run（HPA freeze 之前）：smoke/p2p/reconnect 通过；默认 group-100 1.0 与 agent-32 0.5 超过单宿主容量；记录但不再作为当前默认口径。 |
| [reports/2026-12-k8s-benchmark-v2.md](reports/2026-12-k8s-benchmark-v2.md) | 上一轮 sustainable 默认口径：HPA 冻结、`p2p-100` 100 msg/s 零 deficit、group-100 0.25、reconnect-storm、fake Agent 全部通过；明确 `p2p-300` 是 stress probe。不是生产容量。 |
| [reports/2026-12-k8s-benchmark-v3.md](reports/2026-12-k8s-benchmark-v3.md) | 2026-12-06 的 sustainable 默认回归快照：smoke/p2p-100/group-100/reconnect-storm/fake Agent 全部通过，cAdvisor 证据完整，gateway/msgworker CPU 节流接近 0。与 v2 是不同 run，不能直接当作 like-for-like 回归证明；不是生产容量。 |
| [reports/2026-12-msgworker-tuning.md](reports/2026-12-msgworker-tuning.md) | 2026-12-06 的 msgworker 3-variant CPU sweep（group-100 @0.5 msg/s/user）：提高 CPU 没有清晰收益，chart/lab 默认值保持不变。相对调优探针，不是生产容量。 |
| `test/loadtest/reports/` | 本地原始 JSON/CSV、`summary.md`、metrics/profile snapshots；不随仓库提交，见 [reports/README.md](../../test/loadtest/reports/README.md)。 |
| [../archive/performance-report-2026-06.md](../archive/performance-report-2026-06.md) | 2026-06 单节点 baseline；已被 2026-11 报告取代，只作历史背景。 |
| [../archive/agent-concurrency-2026-12.md](../archive/agent-concurrency-2026-12.md) | 历史 Agent queue/concurrency probe notes。 |

`test/loadtest/reports/` 里的原始 JSON/CSV、`summary.md`、metrics/profile 是**本地证据，不随仓库提交**；`.gitignore` 只保留该目录的 `README.md`，新 run 默认被忽略。`docs/benchmarks/reports/` 下的报告才是 curated 结果；历史报告里的 `test/loadtest/reports/...` 是当时的本地目录名，不代表仓库里仍有这些文件。

新增 report 时只提交 curated Markdown，不提交原始目录；需要比较历史 run 时，先确认本机是否还保留对应证据。

## 4. 新增报告

创建 `docs/benchmarks/reports/<topic>-<YYYYMM>.md`，原始 run 放在本地 `test/loadtest/reports/<topic>-<YYYYMMDD-HHMMSS>/`（不提交）：

- `environment.txt` — commit、宿主、容器限制、Kafka/Mongo 设置；
- 原始 `*.json` / `*.csv`；
- `summary.md` — 问题、场景表、gate pass/fail、本地原始文件路径；
- 可选 `metrics/` 和 `profiles/`。

报告开头写：

```text
> Status: report (YYYY-MM-DD)。这是一次性快照，不代表当前代码的容量。
```

只在校验 profile 和结果一致后，把目录加到本页索引。

## 5. 报告模板

```markdown
# <topic> benchmark — YYYY-MM-DD

> Status: report。Commit: <sha>。Host: <cpu/mem/disk>。

## 问题

## 环境

## 场景与结果

## Gate / 结论

## 资源压力（cgroup）

- Gateway / msgworker 实际 cores vs CPU limit、throttle 比例、working set（从 `resources.json` / `summary.md` 摘录）。
- 如果 `resource_evidence` 是 skip，写清是 RBAC、cAdvisor 不支持还是 `CAPTURE_CGROUP=0`。
- 高 throttle 不是应用回归；只有和同宿主 baseline 的 percentile/deficit 一起读才有意义。

## 原始数据

原始 run 为本地证据，不随仓库提交；这里写本地目录名、关键文件和采集时间，不要放会失效的仓库内链接。

## 限制
```

## 6. 不要做的事

- 不要用不同宿主、replication factor 或 write concern 的结果直接比较。
- 不要把 `client total_pushed` 当群 fan-out 的权威计数；group mode 每个 shard 只统计自己的 `client_msg_id`，gateway metrics 才是 fan-out 事实来源。
- 不要把一次 30s smoke 写成容量结论。
- 不要修改旧报告的数字；新增报告并链接。
