# 已知限制与恢复边界

> Status: current。本文集中记录当前实现仍然存在、但已经被观测或人工流程覆盖的限制。数据归属、投递语义和容量边界见 [guarantees-and-limits.md](guarantees-and-limits.md)，指标清单见 [../reference/metrics.md](../reference/metrics.md)，运行手册见 [../operations/observability.md](../operations/observability.md)。

## 1. MsgWorker / Kafka

### 1.1 consumer 可能在并发 rebalance / leader change 后停止 fetch

kafka-go consumer 在并发 rebalance 和 leader 变更叠加时，可能停止 fetch 但进程仍然存活，consumer group heartbeat 也可能继续正常。外部表现是 broker committed lag 不再下降、没有新的 processed/commit 进度；这不是消息丢失，未提交的消息仍留在 Kafka。

2026-12-06 的多节点 kind lab 并发 rollout drill 中观察到一次该现象；重启 msgworker Pod 后恢复，同一轮的 ACK、Mongo 持久化和可用性 gate 仍通过。

当前检测依赖新增的进度指标，而不是只看 Pod Ready：

- `nonoka_msgworker_kafka_lag` / `nonoka_msgworker_kafka_partition_lag` — broker 侧 committed group lag；
- `nonoka_msgworker_last_fetch_age_seconds` — 最近一次成功 fetch 的年龄；
- `nonoka_msgworker_last_processed_age_seconds` — 最近一次终态处理的年龄；
- `nonoka_msgworker_inflight_messages` / `nonoka_msgworker_oldest_inflight_age_seconds` — 已 dispatch、未到终态的消息；
- `nonoka_msgworker_kafka_lag_last_success_age_seconds` — lag 查询本身是否新鲜；
- `nonoka_msgworker_kafka_fetch_errors_total` / `nonoka_msgworker_kafka_commit_failures_total` / `nonoka_msgworker_kafka_dlq_write_failures_total` — fetch、commit 和 DLQ 写入失败。

对应的告警在 [deploy/observability/alerts.yml](../../deploy/observability/alerts.yml)：`NonokaMsgworkerConsumerStalled`、`NonokaMsgworkerCommitStalled`、`NonokaMsgworkerHandlerStalled` 和 `NonokaMsgworkerLagMetricsStale`。lag 数据过期时先修 Kafka coordinator/网络，不要根据旧 lag 重启。

恢复是**人工/半自动**的：运行 `scripts/msgworker-recover.sh`（或 `make msgworker-recover`）。脚本默认 dry-run，只有 `--execute` 才会给 Deployment 写恢复注解并执行 `kubectl rollout restart`。它会采样所有 Ready 副本，要求 fetch 或 commit 停滞的判定一致；没有 Ready Pod、lag 数据过期、transient retry 或 DLQ 写失败增长、30 分钟冷却未过、或 6 小时内已经重启 3 次时会拒绝恢复。脚本不修改 Kafka offset、消息持久化、排序或 fan-out。

当前**没有**进程内自动重启、liveness 自愈或按 lag 自动扩缩容；Pod Ready 也不能发现这类 stall。

### 1.2 commit tracker 的 rebalance 边界

消息处理完成和 offset commit 之间经过 commit tracker。rebalance 前后到达的 pending completion 可能让已完成的 offset 暂时无法推进，表现为 `commit_pending` 大于 0、`last_commit_age_seconds` 变老，甚至 lag 短暂不降。

新增的 `nonoka_msgworker_commit_pending`、`last_commit_age_seconds`、`commit_failures_total` 是**可观测性**，没有改变低水位/重试语义：系统不会为了追 lag 跳过未提交 offset，也不会把未完成的消息标记为已提交。重启后未提交消息会按 at-least-once 重放，由 Mongo 唯一索引和 canonical message 修复吸收重复。`NonokaMsgworkerCommitStalled` 和恢复脚本只负责发现并重启卡住的 Deployment，不重写 commit tracker 或 Kafka group 状态。

## 2. Gateway readiness 不是依赖健康检查

Gateway `/readyz` 只检查进程是否在 draining 以及 Redis ping 是否成功。Kafka 或 MongoDB 故障时，Redis 仍可用、进程也未 draining，因此 Pod 可以保持 Ready，但消息 publish 或 send receipt 已经失败。这是有意的低开销探针，不是深度依赖检查。

Kubernetes 不会因为 Kafka/Mongo 故障摘除 gateway；需要依赖 publish 错误、`nonoka_gateway_messages_published_total`、send failure 日志和客户端行为判断。不要把 `/readyz` 200 当作完整链路可用。

## 3. Bot worker

bot-worker 目前没有投递队列深度、重试次数、Webhook 成功率等应用级指标；`/metrics` 只有 `nonoka_db_pool_*` 和 Go process/runtime 指标。投递状态以 PostgreSQL `bot_deliveries` 和 Developer Console 为准，排障时需要看 worker 日志和投递记录，不能只靠 Prometheus。

Webhook 投递按 `bot_deliveries` 自动重试（`BOT_MAX_ATTEMPTS`，默认 8），失败记录保留在 console，可通过 `ReplayBotDelivery` API 手动重放；接收方仍必须按 `webhook-id` 去重。`agent-events` DLQ 的 replay 目前是手工流程，没有 bot-worker 侧的自动 DLQ replay 或告警；需要按 Kafka DLQ 工具处理。

## 4. Conversation 摘要是内存中的派生投影

conversation coalescer 把待 flush 的摘要放在进程内存里，按 topic 合并后周期性写 PostgreSQL；优雅停止会执行最终 flush。SIGKILL、节点丢失或容器被强制删除时，最后一个未 flush 的摘要窗口会丢失。

丢的是 conversation 摘要/未读投影，不是消息正文、inbox 或 `topic_seq`：这些已经在 MongoDB 持久化。摘要会在后续消息或读回执推进时继续更新；当前没有独立的 conversation 重建命令。`nonoka_msgworker_conversation_pending_topics` 和 flush 指标只描述 coalescer 状态。

## 5. Reply reconciler 没有退避和优先级

Agent run 完成时如果回复只拿到稳定 `client_msg_id`、还没有 durable `reply_msg_id`，reply reconciler 会按 `r.id ASC` 取前 N 条 pending row（默认 100，最大 500，间隔 10 秒）解析。

如果最早的 pending row 一直不可见（消息尚未出现在读路径），它会持续占用批次窗口，饥饿更新的 row；当前没有 per-row backoff、优先级队列或跳过策略。解析和写入本身是幂等、条件更新的，不会覆盖新 attempt 或新 reply。需要人工检查长期 pending 的 `agent_runs` row。

## 6. PeerBus 跨 Gateway 控制事件可能被丢弃

receipt、read、recall 等控制包通过 Redis pub/sub 的 PeerBus 转发到其他 gateway。接收侧使用有界队列（2048）；队列满时会记录 warning 并**丢弃该次跨节点事件**，没有 metric、重试或持久化。

这只影响实时转发：已经持久化的消息、回执状态和 `topic_seq` 不会被回滚；对端客户端可能收不到这一次实时回执/已读/撤回通知，具体可见性取决于客户端刷新或重连路径。单 gateway 或事件未跨节点时不受影响。

## 7. Agent approval 指标不完整

`nonoka_agent_worker_approvals_total` 目前只在 sweeper 标记 `expired` 时递增；worker 侧没有记录 `approved` / `rejected` 决策。gateway 的审批路径会观察 `nonoka_agent_approval_wait_seconds`，但没有对应的 decision counter。

因此不能只靠 worker metric 计算审批转化率或决策分布；`audit_events` 中的 `approval.*` 记录和审批表状态才是权威来源。需要完整指标时应补 worker/gateway 的 decision counter，而不是从 expiry 推算。

## 8. Lab 与 benchmark 证据边界

- kind lab 是**单 Docker host**：1 control-plane + 3 worker 共享 CPU、内存、磁盘和网络；PostgreSQL、Redis、MongoDB、Kafka、OpenFGA 都是单副本 emptyDir。它只能证明调度、PDB、drain、rollout、HPA、Ingress、NetworkPolicy 和进程故障恢复行为，不是 multi-AZ、节点故障域或生产容量。
- k8s-bench 的 cAdvisor `resources.json` / `resource_pressure` 也来自同一宿主；`resource_evidence` 可能因 RBAC、cAdvisor 不可用或 `CAPTURE_CGROUP=0` 而 skip，skip 不是 pass。
- `PROFILE=1` 的 CPU profile 只在 lab values 中启用，并且需要 `OBSERVABILITY_PPROF_TOKEN`；默认/生产 values 保持 pprof disabled。profile 不随仓库提交。
- kind 首次创建或镜像导入在慢磁盘/高负载宿主上可能超过 10 分钟；Calico rollout 或 API server 可能因此在 `k8s-up.sh` 中出现连接重置/600s 超时。集群通常已经创建成功，可复用并运行 `SKIP_BUILD=1 SKIP_IMAGE_LOAD=1 make k8s-up` 继续安装；不要把这次超时当成应用失败。
- `reconnect-storm` 的 `client_failures` 默认上限是 0，对宿主负载很敏感。2026-12-06 的一次全量复跑在 100 users / 1 msg/s、6,000/6,000 sent、ACK 100%、Kafka Stable/0、DLQ 0 的情况下出现 4 次 connect failure，场景被判 fail；同一集群紧接着单独复跑 `reconnect-storm` 通过。遇到这种差异先看 `send/connect/auth` 分类和宿主 load，再判断是不是应用回归，不要直接把 connect failure 当成消息丢失。
- 原始 benchmark run（JSON/CSV、`summary.md`、metrics、profile）只保存在本地 `test/loadtest/reports/`，`.gitignore` 忽略，不随仓库提交。长期引用的结果整理为 [docs/benchmarks/README.md](../benchmarks/README.md) 索引的 curated report；历史报告里的 `test/loadtest/reports/...` 是当时的本地目录名，不代表仓库仍有该文件。

## 9. 明确非目标 / roadmap

以下不是当前实现承诺，也没有在轻量 closure 中补齐：

- KEDA、自定义 metrics 或按 Kafka lag 的生产级自动扩缩容；chart 的 CPU HPA 只是起点和演练对象。
- PostgreSQL / MongoDB / Redis / Kafka / OpenFGA 的依赖侧 HA、备份/PITR、TLS/SASL、multi-AZ 或跨地域复制。
- 10k 连接、长时间 soak、Bot 大规模 fan-out 或 1000 人群 50 msg/s 的容量认证。
- 运行时 IM-only 二进制或按 profile 裁剪 gateway API；profile 只控制 worker workload。
- conversation coalescer 的 durable outbox / 崩溃后自动重建。
- commit tracker 的 rebalance 语义重写；当前保持低水位和 at-least-once，只补观测。
- reply reconciler 的 per-row backoff、优先级或饥饿保护。
- bot-worker 的自动 DLQ replay、投递队列指标和独立告警。
- msgworker 进程内自动重启或 liveness 自愈；当前恢复依赖告警 + 有界人工脚本。
