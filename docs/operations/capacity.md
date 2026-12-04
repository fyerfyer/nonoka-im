# 容量与扩缩容

本文给出容量起点、连接预算和扩缩容旋钮。具体 benchmark 方法论和报告见 [../benchmarks/README.md](../benchmarks/README.md)；PgBouncer 公式见 [pgbouncer-sizing.md](pgbouncer-sizing.md)。

## 1. 起点配置

下面的数字是单机或小集群的起点，不是生产 SLA。留 10–20% CPU/内存给内核、page cache 和突发流量；PostgreSQL、MongoDB、Kafka 更吃磁盘 IOPS 而不是 vCPU。

| 组件 | 8 vCPU（smoke/dev） | 16 vCPU | 32 vCPU |
| --- | --- | --- | --- |
| gateway | 2 × 0.5 CPU / 512 MiB | 2 × 1 / 768 MiB | 4 × 1 / 1 GiB |
| msgworker | 2 × 1 CPU / 512 MiB | 4 × 1.5 / 1 GiB | 8 × 1.5 / 1 GiB |
| Kafka broker | 1 × 1 CPU / 2 GiB (RF=1) | 3 × 1 CPU / 2 GiB (RF=3) | 3 × 2 CPU / 4 GiB |
| MongoDB | 3-node RS, 0.5 CPU / 1 GiB each | 3-node RS, 0.5 CPU / 1.5 GiB each | 3-node RS, 1 CPU / 3 GiB each |
| PostgreSQL | 1 CPU / 2 GiB | 2 CPU / 4 GiB | 4 CPU / 12 GiB |
| Redis | 0.25 CPU / 256 MiB | 0.5 CPU / 512 MiB | 1 CPU / 2 GiB |
| nginx | 0.25 CPU / 128 MiB | 0.25 CPU / 256 MiB | 0.5 CPU / 512 MiB |
| agent + bot workers | 1 CPU / 1 GiB total | 0.75 CPU / 1.5 GiB total | 1.5 CPU / 2 GiB total |

这些行加总大约等于宿主机大小。把 3 个 Kafka broker 或 3 个 MongoDB 成员放在同一台 16/32 vCPU 机器上只适合故障演练，不能抵抗宿主机故障；生产要把它们分散到不同节点/AZ，并分别做预算。

消息吞吐通常先在存储路径饱和（MongoDB primary write + PostgreSQL conversation update），而不是 Go CPU。用 `make loadtest`、`./bin/loadtest`、gateway/msgworker metrics 和 MongoDB `serverStatus` 测量。

## 2. PostgreSQL 连接预算

每个 Go 进程有自己的 SQL pool。`max_open_conns` 是 per-process 上限，不是预留；所有副本同时 burst 仍可能打满 `max_connections`。

当前默认：

| 进程         | Pool size                         | 默认副本 | 连接数  |
| ------------ | --------------------------------- | -------- | ------- |
| gateway      | 50（`configs/config.scale.yaml`） | 2        | 100     |
| msgworker    | 50（`configs/config.scale.yaml`） | 3        | 150     |
| agent-worker | 30（`configs/agent-worker.yaml`） | 1        | 30      |
| bot-worker   | 30（`configs/bot-worker.yaml`）   | 1        | 30      |
| **总计**     |                                   |          | **310** |

scale Compose 的 PostgreSQL 允许 `POSTGRES_MAX_CONNECTIONS=500`，留约 190 给迁移、admin session、`pg_dump`、监控和突发。增加 `MSG_WORKERS` 每个副本 +50：

```text
2*50 + MSG_WORKERS*50 + agent_replicas*30 + bot_replicas*30 <= max_connections * 0.7
```

`make db-budget` 会读取 `configs/config.scale.yaml`、`config.docker.yaml`、`agent-worker.yaml`、`bot-worker.yaml`，打印 per-process、总和、70% 安全线、PgBouncer server-pool math，并在超预算时非零退出：

```bash
make db-budget
./scripts/db-budget.sh --msgworker 8 --agent-worker 2 --bot-worker 2
./scripts/db-budget.sh --profile docker --gateway 2 --msgworker 3
```

经验规则：

- 总 pool 保持在 `max_connections` 的 ~70% 以下；PostgreSQL 需要 superuser reserved slots 和维护余量。
- `max_idle_conns` 远小于 `max_open_conns`；idle 连接仍占 backend 内存。
- `conn_max_lifetime` 要短于数据库 failover/凭据轮换窗口，让 stale connection 排空。
- 不要通过 transaction-mode pooler 跑迁移；migration runner 需要 session-level `pg_advisory_lock`。Compose 用一次性 `migrate` service 直连 PostgreSQL，应用副本 `DB_MIGRATE=off`。

`internal/metrics/dbpool` 暴露 `nonoka_db_pool_*`；当 `in_use_connections` 长期顶满或 `wait_count_total` 增长时，先扩 pool/加 PgBouncer，再考虑扩 PostgreSQL。

## 3. PgBouncer

`pgbouncer` profile 是 opt-in，使用 transaction pooling，`max_prepared_statements=200` 适配 pgx/GORM。PgBouncer 把很多 client 连接复用到较小的 server pool；设置通过 `PGBOUNCER_*` 环境变量暴露，完整公式见 [pgbouncer-sizing.md](pgbouncer-sizing.md)。

当前 profile 默认：

- `PGBOUNCER_DEFAULT_POOL_SIZE=25`
- `PGBOUNCER_RESERVE_POOL_SIZE=10`
- `PGBOUNCER_MAX_DB_CONNECTIONS=100`
- `PGBOUNCER_MAX_CLIENT_CONN=1000`

每个 pooler 实例的 server-pool burst ceiling 是 35（25+10），低于 100 硬上限。一个 pooler 约 35 个真实 PostgreSQL 连接，两个约 70。应用 pool 可以保持较大，因为 PgBouncer 会复用；保持所有 app pool 总和低于 `pgbouncer_instances * max_client_conn`。

```bash
PGBOUNCER_INSTANCES=2 make db-budget ARGS="--msgworker 16 --agent-worker 2 --bot-worker 2"
docker compose -f docker-compose.scale.yml --profile pgbouncer up -d --build --scale msgworker=3
docker compose -f docker-compose.scale.yml exec pgbouncer \
  psql -h 127.0.0.1 -p 6432 -U nonoka pgbouncer -c 'SHOW POOLS;'
```

如果驱动报 prepared statement 错误，保持 PgBouncer >= 1.21 的 `max_prepared_statements`；仍不行时在 pgx DSN 加 `default_query_exec_mode=exec`（unnamed statements）。Session pooling 是最后手段。

## 4. Kafka

`kafka-init` 是 scale 栈 topic 的事实来源：

| 变量                           | 默认                              | 含义                                 |
| ------------------------------ | --------------------------------- | ------------------------------------ |
| `KAFKA_TOPICS`                 | 六个 IM/agent topic               | 空格分隔的 topic 列表                |
| `KAFKA_IM_PARTITIONS`          | `KAFKA_NUM_PARTITIONS`，再回退 12 | IM topic 分区数；已有 topic 只增不减 |
| `KAFKA_AGENT_EVENT_PARTITIONS` | 64                                | `agent-events` 分区数                |
| `KAFKA_REPLICATION_FACTOR`     | 1（demo）                         | 生产至少 3                           |
| `KAFKA_MIN_INSYNC_REPLICAS`    | RF>=2 时 2，否则 1                | 生产至少 2                           |

- `data.kafka.partitions` 要和 `KAFKA_IM_PARTITIONS` 保持一致；启动时会校验。
- `im-messages` 按 topic key 保序；增加 partition 会改变 key→partition 映射，但不会破坏已有 topic_seq 的顺序（同一 topic 仍在一个 partition）。
- `agent-events` 按 topic key 保序；分区数决定 agent-worker consumer group 的并行上限。
- 生产至少 3 broker、RF=3、`min.insync.replicas=2`；demo 单 broker/RF=1 只用于本地。
- Kafka 的 page cache 不是“空闲内存”，它是 broker 的目的；不要把它算进应用预算。

3-broker KRaft lab 见 [deploy/compose/KAFKA_HA.md](../../deploy/compose/KAFKA_HA.md)；fault drill 见 [../benchmarks/perf-gates.md](../benchmarks/perf-gates.md)。

## 5. MongoDB

- MongoDB 是消息正文、inbox、mention、topic sequence floor、IM files 的权威存储。
- 生产使用 replica set；`write_concern: majority` 是 durable 默认，`w1` 更快但可能丢最近写入。
- `mongo-sharded.yml` 是单 shard 单节点的 dev sandbox，不是 HA 或 benchmark 拓扑。
- 消息搜索默认 Mongo fallback；`messages_topic_time` / `inbox_topic_time` 只在 Mongo search backend 启用时创建，非搜索部署少两项写放大。
- 关注 `db.serverStatus().connections`、replica lag、WiredTiger cache、oplog 窗口和磁盘 IOPS。
- 大群/大历史场景先看 `messages`/`inboxes` 的索引和写入模式，再考虑分片；分片 key 需要覆盖主要查询形状。

PostgreSQL HA / PgBouncer lab 见 [deploy/compose/postgres-ha.md](../../deploy/compose/postgres-ha.md)。

## 6. Redis

- Redis 保存 refresh token、session/routing、gateway heartbeat、Snowflake node lease、push retry queue、Agent run replay；生产 `topic_seq` 不在 Redis。
- 使用 `noeviction` 风格策略，避免 key 被静默淘汰；容量不足时扩容/分片，而不是让 Redis 丢 session。
- 支持 `single` / `sentinel` / `cluster`；cluster 模式要确认 Lua/hash tag 兼容（Agent run replay 已使用 hash tag）。
- 监控 `used_memory`、`evicted_keys`、`connected_clients`、replication lag。
- 丢失 Redis 会要求客户端重新认证，并可能丢运行中 run 的 replay，但不会丢已持久化消息。

## 7. Gateway / MsgWorker / Agent 扩缩容旋钮

| 组件 | 旋钮 | 说明 |
| --- | --- | --- |
| Gateway | `gateway.max_connections`、`max_devices_per_user`、`msg_rate_limit`、`ack_rate_limit` | 单节点连接/限流；多节点用 nginx + dispatch |
| MsgWorker | `consumer_workers`、`consumer_inflight_per_worker` | 与 Kafka partition 数解耦的 keyed worker 并发 |
| MsgWorker | `group_batch_size`、`group_fanout_lanes`、`group_fanout_min_users` | 群批量持久化/推送 lane |
| MsgWorker | `conversation_workers`、`conversation_flush_interval`、`conversation_queue_size` | conversation summary 合并 |
| AgentWorker | `run_workers`、`batch_run_workers`、`claim_batch_size` | interactive/batch 执行并发 |
| AgentWorker | `fair_heads_per_poll`、`fair_runs_per_agent`、`fair_starvation_threshold` | 公平调度 |
| AgentWorker | `run_timeout`、`lease`、`heartbeat`、`max_attempts` | run 租约/重试 |
| Provider | `LLM_PROVIDER_MAX_CONCURRENCY`、`LLM_PROVIDER_CIRCUIT_*`、`LLM_RETRY_*` | 上游并发/熔断/重试 |
| MCP | `MCP_MAX_CONCURRENT_CALLS`、`MCP_MAX_CONCURRENT_PER_SERVER`、`MCP_CIRCUIT_*` | MCP 并发/熔断 |

扩容顺序通常是：先看 Kafka lag 和存储延迟，再调 worker 并发；不要盲目加副本，因为每个副本都会增加 PostgreSQL pool 和下游压力。
