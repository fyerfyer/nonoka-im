# 数据归属、投递语义与容量边界

> Status: current。本文把 nonoka-im 的数据归属、投递保证、故障行为和容量边界集中写清楚；更细的 ID/回执规则见 [message-delivery.md](message-delivery.md)，群 fan-out 见 [hot-group-fanout.md](hot-group-fanout.md)，Agent run 生命周期见 [agent-runtime.md](agent-runtime.md)。

## 1. 先给结论

nonoka-im 的目标是**可学习的轻量 IM + Agent 平台**，不是生产 SLA 产品。它提供 at-least-once 的消息持久化、单 topic 有序、客户端幂等去重、在线推送 best-effort、离线/历史 pull 恢复，以及应用层可演练的 HA 行为；它不提供跨存储事务、端到端 exactly-once、多 AZ 容灾或依赖侧高可用证明。

所有部署都默认依赖外部 PostgreSQL、MongoDB、Redis、Kafka 和 OpenFGA。chart 只管理 gateway、msgworker、agent-worker、bot-worker 和迁移 Job，不管理这些依赖的备份、复制、TLS、SASL 或故障切换。

## 2. 数据归属与一致性矩阵

| 存储 | 权威数据 | 写入与一致性 | 丢失或损坏的影响 |
| --- | --- | --- | --- |
| MongoDB | `messages`、`inboxes`、`mention_inboxes`、`topic_seqs`、IM files、search outbox、agent trigger outbox | 消息正文、收件箱和 `topic_seq` 的权威来源；`topic_seq` 由 per-topic 原子 allocator 分配；`(user_id, topic, client_msg_id)` 唯一索引负责幂等；带 agent trigger 的消息与 outbox 在同一个 Mongo transaction 中提交，普通消息使用幂等 insert + read repair，不是跨文档全局事务。 | 持久化消息、inbox、序列号 floor 或文件丢失属于数据丢失；单节点 lab 的 emptyDir 重建会丢全部数据，必须用 replica set + 备份。 |
| PostgreSQL | users/auth、conversations 摘要与已读游标、groups/group_members、agent runs/versions/approvals/usage、audit_events、bot registry/deliveries、HTTP 幂等键 | 事务边界内的关系数据；conversation 是消息的派生投影，由 msgworker 异步/批量 upsert，`last_seq` 单调，unread 在消息 flush 时增加、由读回执 CAS 减少；写入失败只记录，不回滚已提交的 Mongo 消息，摘要可能滞后。 | 鉴权、会话列表、Agent 状态、群成员读取和管理台受影响；消息正文不丢，但 conversation 摘要可能滞后。 |
| Redis | refresh token、session/routing、gateway heartbeat、Snowflake node lease、push retry queue、Agent run replay、限流与短 TTL 缓存 | 全部是 ephemeral/可重建状态；不是消息正文或 `topic_seq` 的权威存储；生产不能用 eviction 策略静默丢 session。 | 客户端需要重新认证；在线路由和 heartbeat 重建；P2P 推送重试和 Agent run replay 可能丢失；Snowflake lease 丢失会让 msgworker 主动停止并由编排重启。已持久化消息不受影响。 |
| Kafka | `im-messages`、`agent-events` 及其 DLQ/parked topic | 传输与顺序边界，不是归档；`im-messages` 和 `agent-events` 都按 topic key，保证同一 topic 在 dispatch 前有序；consumer 只在 handler 成功或消息安全进入 DLQ 后提交 offset。 | 未提交消息会在恢复后重放；broker 的 retention 到期会删除未消费数据；单 broker/RF=1 的 lab 故障会停摆甚至丢 topic 数据。 |
| OpenFGA | 群成员、Agent 分享、平台管理员等授权关系 | 授权事实源；P2P/system ACL 由 topic 名直接判定，群 topic ACL 仍以 OpenFGA 为准；正向检查有短缓存，写操作会清缓存。 | 授权检查失败时请求 fail closed；群成员关系需要从 PostgreSQL/管理流程修复，缓存会随后过期。 |
| Search（Meilisearch，可选） | 消息搜索索引 | 从 Mongo 派生的 eventually consistent 索引；search outbox 在消息提交后 best-effort 入队，失败不影响消息写入。 | 搜索可能缺文档或暂时不可用；默认 Mongo fallback 仍可查；可用 `cmd/search-index` 重建。 |

一致性规则：

- 没有跨 MongoDB、PostgreSQL、Redis、Kafka 和 OpenFGA 的分布式事务；每个存储只在自己的边界内保证原子性。
- MongoDB 是消息、inbox 和 topic sequence 的权威；PostgreSQL conversation 是投影，允许滞后，不应被当作消息是否存在的依据。
- Agent trigger outbox 与消息同事务，避免“消息已落库但 Agent 永远收不到触发”；search outbox 是派生数据，允许丢失并重建。
- 群成员变更先写 PostgreSQL，再失效 Redis 成员缓存并更新 OpenFGA；失败会重试，读路径仍有 durable membership recheck，不能把缓存当作授权事实源。
- Kafka offset 是消费进度，不是业务幂等键；重复消费由 Mongo 唯一索引和 canonical message 修复吸收。

## 3. 投递语义

### 3.1 发送确认

Gateway 默认使用同步 Kafka producer，`acks=all` 成功后才把 publish 视为接受；客户端收到的是“已进入 Kafka”，不是“已持久化”。真正的持久化确认是 msgworker 写入 MongoDB 后返回的 send receipt（`msg_id`/`topic_seq`）。客户端断线或丢失 receipt 时，用稳定 `client_msg_id` 查询 `GET /v1/message/by-client-id/{clientMsgId}` 修复，而不是扫描 pull 页。

Kafka 可能重复投递，MongoDB 可能被重放；两者都按 at-least-once 处理。`client_msg_id` + 唯一索引保证一个幂等键最多对应一条 canonical 消息，重复写入只做 receipt-only repair，不会二次 fan-out。

### 3.2 在线推送与 durable pull

在线推送是 best-effort：Gateway 每条连接的 data/stream lane 有 frame 和字节上限，慢消费者会丢帧并计数；msgworker push shard queue 满时也会丢弃 live push。持久化消息不会因推送失败而删除，客户端通过 `topic_seq` gap 检测和 pull/历史接口恢复。

P2P/system 推送失败会进入 Redis 延迟重试队列，最多 3 次、指数退避；重试队列本身也是 ephemeral，Redis 丢失或超过 TTL 后不再重试，最终仍以 pull 为准。

群消息不进入 per-recipient 重试队列。群 fan-out 按 recipient hash 拆成最多 `group_fanout_lanes` 条有序 lane，单个用户固定映射到一条 lane；一个 batch 对每个用户只发一个 `CMD_NOTIFY_BATCH`，客户端回一个 `CMD_ACK_BATCH`。丢失的群帧由客户端按 `topic_seq` gap sync/pull 恢复，避免 1000 人群产生重试风暴。

### 3.3 Agent 与 Bot

Agent run 是 at-least-once 执行：Kafka 触发按 topic 保序，consumer 幂等落 queued run，worker 用 lease + attempt fence claim；worker 崩溃后 sweeper 回收 stale run。终态写入、回复消息和 terminal event 都带 attempt fence，旧 attempt 不能覆盖新 attempt；回复使用稳定 `client_msg_id`，重复回复会被去重。外部工具有副作用时仍可能被重复调用，工具自身必须幂等或要求审批。

Bot Webhook 投递是 at-least-once，顺序是 best-effort；`webhook-id` 在重试间保持稳定，接收方必须按它去重。

### 3.4 顺序与去重边界

- 同一 topic 内，客户端观察到的 `topic_seq` 单调递增；不同 topic 之间没有顺序关系。
- `topic_seq` 在生产使用 MongoDB durable allocator，Kafka rebalance 后不复用低区间；Redis `INCR` 只是测试/嵌入 fallback，不能用于多 writer 生产。
- 群 ACK 会聚合，不产生 per-recipient `delivery_status` 行；P2P/system ACK 才更新 inbox。
- 回执和已读以 `(topic, topic_seq)` 为权威定位键，不信任客户端传来的 `msg_id`。

## 4. 失败模型

| 故障 | 已经确认的行为 | 恢复方式 |
| --- | --- | --- |
| Gateway 正常 drain（SIGTERM） | `/readyz` 先返回 503，停止 Redis 心跳广告，向连接发 1001 close frame，等待 handler/连接结束；未完成连接在 25s drain deadline 后被 force close。 | 客户端自动重连到其他 gateway；已进入 Kafka 的消息由 msgworker 继续持久化。 |
| Gateway Pod 被 SIGKILL / 节点丢失 | 旧连接没有 close frame；已接受进 Kafka 的 publish 仍在；尚未得到 Kafka ACK 的 publish 对客户端是 ambiguous。 | SDK 重连并通过 `gatewayUrls` 轮换；用 `client_msg_id` 重试/查询，Kafka 和 Mongo 的幂等路径吸收重复。 |
| msgworker Pod kill / Kafka rebalance | 未提交 offset 的分区会被新 consumer 重放；同一 topic 的 keyed dispatcher 保持顺序；启动时把 `topic_seqs` 抬到已持久化最高 seq，避免回退。 | 等待 Kafka consumer group Stable/lag 0；重复消息由唯一索引修复；poison message 进 DLQ。 |
| msgworker 优雅停止 | 停止消费、drain 进行中的 batch，并在 bounded shutdown 内退出；未完成的消息留在 Kafka。 | 新副本继续消费；无需人工 replay，除非 DLQ 非零。 |
| Redis 丢失或不可用 | session/refresh token 失效，客户端需重新登录；routing/heartbeat 重建；push retry queue 和 Agent run replay 可能丢失；Snowflake lease 丢失会主动停止 msgworker，避免 node ID 复用。 | 恢复 Redis 后重新认证；编排重启 msgworker 并重新获取 lease；消息和 seq 从 Mongo 恢复，不丢已持久化消息。 |
| MongoDB 瞬时错误 / 主从切换 | msgworker 对 transient error 持续重试且不提交 offset；在线 pull/搜索读取可能短时失败；send receipt 延迟。 | 等 Mongo 恢复后自动重放；使用 replica set、majority write concern 和重试写入。 |
| MongoDB 单节点/lab 数据丢失 | emptyDir 或单节点损坏会丢消息、inbox、seq floor 和文件；应用无法从 PostgreSQL 重建消息正文。 | 只能从备份恢复；生产必须使用 replica set、PITR/备份并演练恢复。 |
| PostgreSQL 瞬时错误 / 重启 | 鉴权、conversation 摘要、群成员、Agent 状态和 Bot 投递受影响；需要读群成员的 msgworker 路径会重试且不提交 offset；P2P 消息仍可先落 Mongo。 | 群消息路径在 PostgreSQL 恢复后重放；已提交消息的 conversation 摘要可能滞后，但不会被当作消息权威。 |
| Kafka broker 丢失 | 生产 RF=3/min ISR=2 时，`acks=all` 在 quorum 内成功；broker 不足时 producer 报错、consumer 停在这个 partition 上等待。 | 等 ISR 恢复；不要让 gateway 在 Kafka 失败时假装接受；单 broker lab 只能验证进程故障。 |
| Agent worker SIGKILL | lease 到期后单 leader sweeper 回收，attempts 增加、attempt_id 变化；旧 worker 的终态写入被 fence 拒绝。默认 `lease=180s`、`sweep_interval=30s`，HA lab 使用 15s/2s。 | 等 sweeper 重新 queue；检查 `nonoka_agent_worker_stale_runs_requeued_total`；外部工具副作用需人工核对。 |
| Agent worker 优雅停止 | 停止 claim，drain 未开始的 claim 并释放 lease；进行中的 run 在 `AGENT_SHUTDOWN_GRACE` 内完成或释放。 | survivor 接管；D1 drill 要求不留下过期 lease。 |
| Bot worker 崩溃 / Webhook 超时 | `bot_deliveries` 保留投递状态并按策略重试；接收方可能收到重复请求。 | 按 `webhook-id` 去重；查看投递日志和重试次数。 |
| Search 后端不可用 | 消息写入和 IM 主链路不受影响；搜索可能返回 unavailable 或旧结果。 | 修 Meilisearch 后用 `cmd/search-index` 重建；Mongo fallback 仍可用。 |

## 5. 容量边界

- **一个 topic 就是一条有序 lane。** `im-messages` 按 topic key，同一 topic 的持久化、`topic_seq` 分配和 fan-out 都围绕这一条 key 串行化；增加 Kafka partition 只能并行不同 topic，不能把单个热 topic 拆成多个 writer。
- **热群的上限来自单 topic lane + fan-out。** 群消息默认 `group_batch_size=32`、`group_fanout_lanes=4`；1000 人群默认使用约 4 条 250 人的有序 lane，单个 chunk 最多 64 条消息或约 1 MiB。1000 成员 × 50 msg/s 意味着约 50k 逻辑 push/s，这不是当前目标，也没有被验证。
- **已测 envelope 是 lab 回归，不是容量承诺。** 2026-12 的单宿主 12 vCPU/15 GiB kind lab 上，100 人群、每用户 0.25 msg/s 的 group 场景是 sustainable 默认；每用户 1.0 msg/s 因 fan-out 写/推送容量失败。32 用户 Agent 0.1 msg/s 是默认，0.5 msg/s 超过 fake runtime/单 PostgreSQL/单 Mongo 的 drain 速率。P2P 100 用户 1 msg/s 通过；P2P 300 用户 1 msg/s 是 stress 探针，不能写成 300 msg/s 容量。
- **依赖容量通常先于 Go CPU 饱和。** MongoDB primary write、PostgreSQL conversation upsert、Kafka broker 和单宿主网络是常见瓶颈；每个 msgworker/agent/bot 副本都会增加 PostgreSQL 连接池，扩副本前先做连接预算。
- **Kafka partition 是并行上限。** `agent-events` 的分区数限制 agent-worker consumer group 的并行度；副本数超过分区数只会空转。`im-messages` 的 partition 数不改变同一 topic 的顺序，但会影响跨 topic 的并行。
- **单宿主 kind lab 不是生产容量。** 1 control-plane + 3 worker 共享一个 Docker host 的 CPU、磁盘和网络；它只能证明调度、PDB、drain、rollout、HPA、Ingress、NetworkPolicy 和故障恢复行为。

## 6. 明确非目标

- 不提供 multi-AZ、跨地域复制、节点/磁盘/网络分区容灾证明。
- 不提供 PostgreSQL、MongoDB、Redis、Kafka、OpenFGA 的高可用、备份、PITR 或容量保证；这些由部署方负责。
- 不提供 Kafka/Redis 的 TLS/SASL 配置；lab 使用明文连接，生产由依赖侧或网络层补齐。
- 不提供 KEDA、自定义 metrics 或按 Kafka lag 的生产级自动扩缩容；chart 的 CPU HPA 只是起点和演练对象。
- 不提供“运行时 IM-only 二进制”。`cmd/nonoka-im` 始终构造 Agent/Bot/OpenFGA/PostgreSQL/Mongo 服务；profile 只关闭 worker 进程，不裁剪 gateway 的 API 或依赖。
- 不提供端到端 exactly-once，也不保证外部工具/Webhook 副作用只执行一次。
- 不以 10k 连接、长时间 soak、Bot 大规模 fan-out 或 1000 人群 50 msg/s 为目标；这些没有当前证据。
- 不提供多租户、cell 路由、跨集群复制或按租户隔离的容量模型。
- **已知限制与恢复边界：** Kafka consumer 在并发 rebalance/leader change 后可能停止 fetch。现在用 broker committed lag、fetch/processed/commit age、inflight、`commit_pending` 和失败计数配合 `NonokaMsgworker*Stalled` 告警检测；`scripts/msgworker-recover.sh`（默认 dry-run，30 分钟冷却 + 6 小时/3 次预算）提供有界的人工恢复，但**没有进程内自动重启**。commit tracker 的 rebalance pending、gateway readiness 深度、bot-worker 指标、conversation coalescer、reply reconciler、PeerBus 等限制见 [known-limitations.md](known-limitations.md)。

## 7. 如何验证这些说法

- 消息语义和重复/重放：`make test` 中的 `test/integration`，以及 [message-delivery.md](message-delivery.md) 的不变量。
- 应用层 HA：`make k8s-up` 后运行 `make k8s-ha-drill`、`make k8s-fault-gateway`、`make k8s-fault-msgworker`、`make k8s-fault-agent`；结果只对 lab 有效。
- 部署回归与容量边界探测：`make k8s-bench`，方法见 [../benchmarks/k8s-benchmark.md](../benchmarks/k8s-benchmark.md)。
- 发布前门禁：`make test-release-gate`。
- 具体数字和失败解释只写在 [../benchmarks/reports/](../benchmarks/reports/)；不要从本文推断生产 SLA。
