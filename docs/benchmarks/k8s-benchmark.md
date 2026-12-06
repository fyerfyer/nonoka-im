# Kubernetes 部署回归压测

`scripts/k8s-bench.sh` 在 kind 多节点 HA lab 上跑一组固定的 IM / Agent 负载，用同一份应用镜像和资源限额比较部署形态的行为变化。它回答的是“这次改动有没有让 K8s 部署退化、HA 路径是否仍然工作”，**不是**生产容量或 SLA 结论。

方法论总览见 [README.md](README.md)；kind lab 的创建和清理见 [../operations/kubernetes.md](../operations/kubernetes.md)。

## 1. 测量方法

1. **同一个镜像、同一组限额。** K8s 和 Compose 对比必须来自同一个 commit、同一个镜像 tag、同一组 CPU/memory limits 和 durability 配置。环境写进 `environment.txt`，没有这些元数据的结果不可比。
2. **Setup 在测量窗口之外。** token 注册/登录、group 创建、Agent 创建和分享都由脚本在场景开始前完成；`bin/loadtest -setup-only`、`-group-setup` 和 `bin/agent-load -setup-only` 的结果会缓存在 `STATE_DIR`（默认 `${TMPDIR:-/tmp}/nonoka-k8s-bench`）。
3. **Warmup → measure → cooldown。** 每个场景先跑 warmup，再进入固定 measured window，最后保留 cooldown 让 late ACK、receipt、push 和 terminal run event 排空。报告里的计数器是 cooldown 后的值。
   - **默认冻结 HPA。** 脚本把 gateway/msgworker 的 HPA `minReplicas`/`maxReplicas` 临时设为当前副本数，避免测量窗口内的 scale-down 杀掉连接、制造 send failure；结束或中断时恢复原值。HPA 行为由独立的 `make k8s-drill-hpa` 验证。需要测量 autoscaling 本身时设置 `FREEZE_HPA=0`，并在报告里注明。
4. **服务端证据独立采集。** 每个场景在负载前/后各抓一次每 Pod `/metrics`（`kubectl exec`，gateway 8000、msgworker 18001、agent-worker 8091）、`kubectl top pods`、`kubectl top nodes`、Kafka consumer-group describe/state/lag 和 DLQ end offsets。缺失的证据不会被当成 0。注意 `/metrics` 的 before/after delta 覆盖整个 load generator 进程（含 warmup 和 cooldown），而客户端 percentile 只统计 measured window；两种口径不要混用。HPA 或 pod replacement 会改变 per-pod 集合，聚合 delta 只作证据，per-pod `.prom` 才是审计来源。
5. **Percentile 不跨进程合并。** `bin/loadtest` 报告自己的 p50/p95/p99；group 多 shard 时，aggregate 取各 shard p95/p99 的**最大值**作为保守上界，不做统计合并。Push counter 只覆盖本进程产生的 `client_msg_id`，fan-out 总量以 gateway `/metrics` 为准。
6. **一轮一个场景。** 场景之间等待 Kafka group Stable、lag 0；Agent 场景还会等待 `agent_runs` 排空。场景失败不会阻止后续场景继续跑，但最终 exit code 会反映失败。

### 1.1 Compose 对比

Compose baseline 用同一套 `bin/loadtest` / `cmd/agent-load` 场景，在 `make demo-perf`（推荐）或 `make demo-scale` 上跑；环境单独记录，不能把 Compose 和 kind 的 percentile 合成一组。报告里只写相对开销（Service / Ingress / CNI、资源竞争、单 broker 等），不要写容量提升或生产 SLA。

`scripts/k8s-bench.sh` 只驱动 kind 集群；Compose 对比可使用 `scripts/perf-gates.sh`、`scripts/loadtest-group.sh` 和已有的 Agent matrix 文档，注意保持 users/rate/duration/warmup/cooldown 一致。

## 2. 场景与模式

`BENCH_MODE` 决定默认负载档位：

| 模式 | 默认集合 | group-100 rate | agent-32 rate | 用途 |
| --- | --- | --: | --: | --- |
| `sustainable`（默认） | `smoke,p2p-100,group-100,reconnect-storm,agent-32` | 0.25 msg/s | 0.1 msg/s | 可重复的部署回归；offered load 必须基本跑满 |
| `stress` | `smoke,p2p-300,group-100,reconnect-storm,agent-32` | 1.0 msg/s | 0.5 msg/s | 容量边界探测；允许出现 saturated，但不算 pass |

`SCENARIOS=all` 会跑全部 8 个场景，并自动选择 stress 档位；如果显式写了 `BENCH_MODE=sustainable SCENARIOS=all`，脚本会报错而不是悄悄把压力场景当可持续结果。`p2p-300`、`group-1000`、`ack-50k` 是 stress-only：在 sustainable 模式下必须显式设置 `BENCH_MODE=stress` 才能运行。`p2p-300` 是压力探针，不是默认回归场景。

| 场景 | 用户 | rate/user | 窗口 | shards | 客户端 | 用途 |
| --- | --: | --: | --- | --: | --- | --- |
| `smoke` | 20 | 0.5 msg/s | 20s | 1 | raw p2p | 最短的 auth/connect/persist 冒烟 |
| `p2p-100` | 100 | 1 msg/s | 60s | 1 | SDK p2p（pipeline） | sustainable 默认的公开 SDK P2P ring |
| `p2p-300` | 300 | 1 msg/s | 60s | 1 | SDK p2p（pipeline） | stress-only：300 msg/s 的 SDK P2P 探针 |
| `group-100` | 100 | 0.25 / 1.0 msg/s | 60s | 1 | raw group | 100 人群 fan-out / ACK；stress 用 1.0 |
| `group-1000` | 1000 | 0.05 msg/s | 60s | 4 | raw group | stress-only：1000 人群、约 50 msg/s 入站 |
| `ack-50k` | 1000 | 0.05 msg/s | 60s | 8 | raw group + `-auto-ack` | stress-only：约 50k notify ACK/s 的 receipt/control lane |
| `reconnect-storm` | 100 | 1 msg/s | 60s | 1 | SDK p2p（pipeline） | 每 10s 强制 10 个用户重连；允许 25% deficit |
| `agent-32` | 32 | 0.1 / 0.5 msg/s | 60s | 1 | `cmd/agent-load` | fake runtime 的 Agent 端到端 run/reply |

SDK p2p 场景默认加 `-sdk-pipeline -sdk-inflight 32`，避免 SDK 发送端退化成“一次只发一条”的 closed-loop，从而把 offered load 卡在 generator 侧。可用 `SDK_PIPELINE=0` 关闭，或用 `SDK_INFLIGHT=<n>` 改并发上限；JSON 报告的 `sdk_pipeline` / `sdk_inflight` 记录实际使用的值（非 SDK 或未启用 pipeline 时为 `false` / `0`）。`-sdk-inflight 0` 仍表示按 rate 自动推导，并只对自动值保留 16 的上限。

环境变量可覆盖所有选中场景的 `USERS`、`RATE`、`DURATION`、`WARMUP`、`COOLDOWN`；`SHARDS` 和 `AUTO_ACK` 只作用于 group 场景。覆盖后仍会校验 `users >= shards`、rate > 0、deficit 阈值在 0–100 等约束。Agent setup 默认 `AGENT_HOT_AGENTS=0`（每用户一个 Agent），避免共享 Agent 的 run quota 影响测量；需要 hot shared-agent 路径时显式覆盖。

## 3. Gate

| Gate | Pass 条件 |
| --- | --- |
| load generator / report | 进程 exit 0 且写出合法 JSON |
| sends completed | `total_sent > 0`（Agent 为 `sent > 0`） |
| offered load delivered | `expected_sends`、`total_sent` 和 `sent_deficit_pct` 满足 deficit 阈值；sustainable 超限为 fail，stress 超限为 saturated |
| publish ACK ratio | `total_acked / total_sent >= ACK_RATIO_MIN`（默认 99%） |
| client failures | IM `send + connect + auth` 不超过 `FAILURES_MAX`（默认 0）；Agent `send_errors + connect_errors` 不超过 `AGENT_FAILURES_MAX`（默认 1，吸收 fake runtime/依赖的一次瞬时发送错误） |
| reconnects positive | 仅 `reconnect-storm`，`reconnects > 0` |
| Kafka Stable + lag 0 | 相关 consumer group 在 `LAG_TIMEOUT` 内达到 `Stable` 且总 lag 0；Agent 场景同时检查 IM 和 agent group |
| DLQ unchanged | `im-messages-dlq` 与 `agent-events-dlq` 的 end-offset delta 都为 0 |
| agent runs completed | `runs_completed > 0` |
| agent terminal accounting | `completed + failed + cancelled + timed_out == sent` |
| agent queue idle | `agent_runs` 没有 queued/running/waiting_approval 残留 |
| agent no duplicate replies | 自 measured window 起没有重复 message/inbox reply 文档 |
| component metrics | gateway/msgworker（Agent 场景再加 agent-worker）before+after `/metrics` 都存在 |
| kubectl top | before+after `kubectl top pods/nodes` 都成功 |

### 3.1 Deficit 与饱和语义

`offered_load_delivered` 用 `expected_sends`（scheduler 在 measured window 内应产生的发送数）和 `total_sent`（实际完成的发送）计算 deficit；aggregate 报告里的 `sent_deficit_pct` 会作为辅助证据写入 gate detail，但 gate 以两列原始计数重新计算，避免旧报告字段缺失或不一致时误判。默认 `MAX_SENT_DEFICIT_PCT=5`；`reconnect-storm` 会主动断开连接，默认放宽到 25%。显式设置 `MAX_SENT_DEFICIT_PCT` 后对所有场景生效。Agent 场景没有 `expected_sends`，不套用该 gate，仍由 `agent_terminal_accounting` / `agent_queue_idle` / duplicate-reply gate 负责。

- **sustainable**：deficit > 阈值是 `fail`。ACK 了实际发出的消息不代表跑满了 offered load，所以 3922/18000 这类结果不会被判 pass。
- **stress**：deficit > 阈值时 gate 记为 `saturated`，场景状态也是 `saturated`。saturated 不是 pass：脚本 exit 2，整体 summary 会单列饱和场景和 gate detail。只有 deficit 在阈值内，stress 场景才可能 pass。

Kafka、MongoDB、PostgreSQL 或 metrics-server 不可用时，对应 gate 标记为 **skip**，并写明原因。**skip 不是 pass**：只要没有 fail 但存在 skip，整体状态是 `incomplete`，脚本 exit 2。`saturated` 同样不是 pass，也走 exit 2。Exit code：0 全部 gate pass；1 有 fail 或场景无法运行；2 无 fail 但有 skip 或 saturated。

## 4. 运行

前置条件：

- `make k8s-up` 已创建 `nonoka-ha` lab（1 control-plane + 3 workers，Calico + metrics-server + Traefik），且 `scripts/lib/k8s.sh` 存在。
- 本机 `kubectl`、`curl`、`go`（`BUILD=1` 时）、`jq` 可用。
- 如需复用上次的 token/group/Agent state，传入 `SKIP_SETUP=1`；JWT TTL 约 1 小时。

```bash
# 创建 HA lab
make k8s-up

# 默认 sustainable 场景（smoke + p2p-100 + group-100@0.25 + reconnect + agent@0.1）
make k8s-bench

# 压力探针：p2p-300（显式 stress）
make k8s-bench ARGS="BENCH_MODE=stress SCENARIOS=p2p-300"

# stress 的 opt-in 大场景
make k8s-bench ARGS="BENCH_MODE=stress SCENARIOS=group-1000,ack-50k"

# 全部场景（自动选择 stress 档位；结果不是可持续回归）
make k8s-bench ARGS="SCENARIOS=all"

# 复用 token/group/agent state，不重新注册
make k8s-bench ARGS="SKIP_SETUP=1"

# 先看计划，不碰集群、不构建
DRY_RUN=1 ./scripts/k8s-bench.sh
DRY_RUN=1 BENCH_MODE=stress ./scripts/k8s-bench.sh

# 清理
make k8s-down
```

`make k8s-bench` 会把 `ARGS` 原样传给脚本。直接调用时同样支持 `BENCH_MODE`、`SCENARIOS`、`MAX_SENT_DEFICIT_PCT`、`SDK_PIPELINE`、`SDK_INFLIGHT`、`USERS`、`RATE`、`DURATION`、`WARMUP`、`COOLDOWN`、`SHARDS`、`MIN_NODES`、`BUILD=0`、`OUT_DIR` 等环境变量。完整列表见脚本头部 `--help`。

单节点快速 lab 可以用 `make k8s-kind-up`，但 benchmark 默认要求 4 个 Ready 节点；仅当明确只做功能冒烟时设置 `MIN_NODES=1`，并在报告里标注这不是 HA lab 结果。

## 5. 输出

默认输出到 `test/loadtest/reports/k8s-bench-<YYYYMMDD-HHMMSS>/`：

```text
summary.json / summary.md        整体 gate、场景表、headline
environment.txt                  commit、节点、CNI、Ingress、镜像、资源、Kafka、Mongo
environment/                     原始 nodes/deployments/ingress/kafka-topics/configmaps 等
setup/                           token / group / agent setup 日志
<scenario>/summary.json|md       单场景 gate 和证据
<scenario>/loadtest.json|log     P2P / reconnect 原始报告
<scenario>/group/shard-*.json    group 每个 shard 的原始报告和 aggregate.json
<scenario>/agent-load.json|log   Agent 原始报告
<scenario>/metrics/{before,after}/<component>/<pod>.prom
<scenario>/metrics.json          按 metric 的 before/after/delta
<scenario>/top/                  kubectl top pods/nodes
<scenario>/kafka/                group describe、state/lag、DLQ offsets
```

`summary.md` 的场景表包含 Offered / Sent / Deficit %，stress 饱和场景会额外列出 `saturated` gate detail。SDK 报告里的 `sdk_pipeline` / `sdk_inflight` 记录 generator 是否启用 pipelined 发送以及每用户并发上限；它们为 false/0 时，SDK 路径仍是 closed-loop，不能把 sent 当作 generator 不受限的证据。

原始目录是本地证据，按仓库约定不提交（通常由 `.gitignore` 忽略）；需要长期保留的结果应整理成 curated report，而不是直接提交整个 `k8s-bench-*` 目录。

## 6. 新增 curated report

1. 先完成一次真实运行。`summary.json` 有 `fail`、`saturated` 或 `incomplete` 时都不要隐藏：`fail` 先判断是应用回归还是 lab 容量上限；`saturated` 表示 stress 下 offered load 没跑满，应写成容量边界而不是通过结果；`incomplete` 逐条说明哪些 gate skipped、为什么。
2. 复制 `docs/benchmarks/reports/2026-12-k8s-benchmark.md` 模板，改成实际日期和 topic。
3. 从运行目录摘录 **同一份** 环境、场景表、gate 和 percentile，附上原始目录/commit；不要手写未出现在报告里的数字。
4. 在 [README.md](README.md) 的报告索引中登记，并写明 kind 单宿主限制。
5. 不要修改旧报告的数字；新增报告并链接。

## 7. 限制

- **kind 是单 Docker host。** 所有节点共享宿主 CPU、内存、磁盘和网络；worker 之间的“网络”不是多物理机网络，不能证明 multi-AZ、生产网络或节点级故障域。
- **依赖仍是 lab 单副本。** PostgreSQL、Redis、MongoDB、Kafka、OpenFGA 都是单副本 emptyDir；Kafka RF=1、单 broker。Kafka group/lag/DLQ gate 证明消费路径，不证明 broker HA。
- **共享 CPU/IO 会让 percentile 抖动。** 同一宿主上的 load generator、Traefik、应用和依赖会互相争抢资源；只比较同一宿主、同一 commit、同一配置下的相对变化。
- **Ingress 路径包含 Traefik。** `BASE_URL`/`WS_URL` 走 Traefik NodePort；结果包含 Ingress 开销，不能直接等同于 ClusterIP/生产 LB。
- **Agent 使用 fake runtime。** `agent-32` 不调用真实模型，只测 IM dispatch、queue/claim/run event/reply 路径；不是 provider latency、token throughput 或成本 benchmark。
- **单 load-generator 宿主。** 高 users/rate 时生成器自己可能先饱和；看 `skipped_ticks`、`scheduler_lag_ms`、`send/connect failures`，更大规模需要 shard 或多台生成器。
- **报告不是生产容量。** 不要把 kind smoke、单次 60s run 或 Compose 对比写成 SLA、容量上限或生产 HA 结论。
