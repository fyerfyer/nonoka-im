# 配置参考

> 完整 schema 见 [internal/conf/conf.proto](../../internal/conf/conf.proto)。本文解释优先级、文件矩阵和最常改的字段；字段冲突时以 proto/代码为准。

## 1. 优先级

所有进程的配置优先级：

```text
built-in defaults < YAML 文件 < 环境变量
```

- `-conf` 指向单个 YAML 文件；Kratos 的 file source 会合并目录里的每个文件，所以不要把整个 `configs/` 目录挂成 `/data/conf`。
- Secrets 只放环境变量或 secret manager，不写进 `configs/*.yaml`。
- `LOG_LEVEL` 默认 `info`；`debug` 会打印 per-message/per-RPC 日志，在 fan-out 场景开销很高，只用于短时排查。

## 2. 配置文件矩阵

| 文件 | 用途 |
| --- | --- |
| `configs/config.yaml` | 本地开发默认：HTTP 8000 / gRPC 9002，直连本机基础设施 |
| `configs/config.local-infra.yaml` | 本机二进制直连 demo 基础设施容器：PostgreSQL 5432、Redis 6380、MongoDB 27017、Kafka 9092 |
| `configs/config.docker.yaml` | demo 容器内使用；Compose 显式传入 |
| `configs/config.scale.yaml` | scale demo：2 gateway、nginx、3 节点 Mongo RS、12 Kafka partitions |
| `configs/config.perf.yaml` | lean perf stack：搜索关闭，资源限制由 `make demo-perf` 注入 |
| `configs/config.cluster.yaml` | Redis Cluster benchmark |
| `configs/config.test.yaml` / `config.test.gateway1/2.yaml` | 双网关/手动联调 |
| `configs/agent-worker.yaml` | Agent worker：Kafka `agent-events`、run pool、fair scheduler、observability |
| `configs/bot-worker.yaml` | Bot worker：Kafka `agent-events`、Webhook delivery、observability |

## 3. 关键配置段

### `server`

```yaml
server:
  http:
    addr: 0.0.0.0:8000
    timeout: 30s
  grpc:
    addr: 0.0.0.0:9002
    timeout: 30s
```

gRPC 是内部 PushService 控制面，不要公开暴露；所有 PushService 方法要求 `INTERNAL_PUSH_TOKEN`。

### `data.database`

```yaml
data:
  database:
    driver: postgres
    source: host=127.0.0.1 user=postgres password=root dbname=nonoka_im port=5432 sslmode=disable
    max_open_conns: 50
    max_idle_conns: 10
    conn_max_lifetime: 1800s
```

连接预算见 [../operations/pgbouncer-sizing.md](../operations/pgbouncer-sizing.md)。所有进程的 pool 总和必须低于 PostgreSQL `max_connections`（或走 PgBouncer）。

### `data.redis`

```yaml
data:
  redis:
    mode: single # single | sentinel | cluster
    addr: 127.0.0.1:6379
    # sentinel:
    # addrs: ["sentinel-1:26379", "sentinel-2:26379"]
    # master_name: mymaster
    # cluster:
    # addrs: ["redis-1:6379", "redis-2:6379", "redis-3:6379"]
```

Redis 保存 refresh token、session/routing、gateway heartbeat、Snowflake node lease、push retry queue、Agent run replay；生产 `topic_seq` 使用 MongoDB allocator，Redis 只是 fallback。Redis 丢失后客户端需要重新认证，但不会丢已持久化消息。

### `data.mongodb`

```yaml
data:
  mongodb:
    uri: mongodb://127.0.0.1:27017
    database: nonoka_im
    write_concern: majority # w1 | majority | majority_jfalse
```

- `w1`：快，但副本集故障时可能丢最近写入。
- `majority`：`w=majority, j=true`，durable，慢一些；demo/scale 默认。
- `majority_jfalse`：`w=majority, j=false`，折中。

MongoDB 是消息正文、inbox、mention、topic sequence floor 的权威存储。生产用 replica set；`mongo-sharded.yml` 只是 dev sandbox，不是 HA 或 benchmark 拓扑。

### `data.kafka`

```yaml
data:
  kafka:
    brokers: ["127.0.0.1:9092"]
    topic: im-messages
    partitions: 3
    dlq_topic: im-messages-dlq
    consumer_group: msgworker-group
    required_acks: all
    async: false
    max_retries: 3
    transient_max_retries: -1
    transient_backoff: 1s
    dlq_replay_enabled: true
    dlq_replay_interval: 5s
    dlq_max_replays: 5
```

- `required_acks: all` + `async: false`：Gateway 在 Kafka 确认后才回复客户端。
- `transient_max_retries: -1`：依赖故障（DB/broker timeout）持续重试到恢复；poison message 才进 DLQ。
- `partitions` 是期望分区数，启动时用于校验；scale/demo 默认 12，本地默认 3。
- `agent-events` 默认 64 分区（`configs/agent-worker.yaml`），按 topic key 保序。

### `dispatch`

```yaml
dispatch:
  gateways:
    - node_id: default
      gateway_url: ws://127.0.0.1:8000/ws
      gateway_grpc_addr: 127.0.0.1:9002
  strategy: consistent_hash # consistent_hash | least_connections
  heartbeat_interval: 10s
  node_ttl: 30s
```

多 gateway 时要么配置静态列表，要么依赖 Redis heartbeat 自动发现。每个节点 `node_id` 必须唯一；动态 gateway id 必须提供自己的 `GATEWAY_WS_ADDR` / `GATEWAY_GRPC_ADDR`。

### `gateway`

```yaml
gateway:
  heartbeat_interval: 30s
  heartbeat_timeout: 90s
  read_timeout: 60s
  write_timeout: 10s
  recall_window: 120s
  msg_rate_limit:
    msg_per_sec: 10
    burst: 20
  max_connections: 10000
  max_devices_per_user: 8
  auth_timeout: 10s
  ack_rate_limit:
    msg_per_sec: 200
    burst: 1000
  allowed_origins:
    - http://localhost:3001
  cors_origins:
    - "*"
```

- `msg_rate_limit` 是 per-connection publish 限流；超限返回 error packet，不断连接。
- `ack_rate_limit` 是 per-connection ACK/read/pull 限流；支持每消息 ACK + batch ACK。
- `max_connections` 是 per-gateway 上限；`max_devices_per_user` 是跨 gateway 的账号级设备上限（Redis-backed）。
- `allowed_origins` 为空时允许所有 origin（开发默认）；生产必须显式设置。

### `auth`

```yaml
auth:
  jwt_secret: change-me-in-production
  token_ttl: 86400s
  refresh_token_ttl: 2592000s
  bcrypt_cost: 10
  rate_limit:
    login_ip_per_minute: 10
    login_user_per_minute: 5
    register_ip_per_minute: 5
    refresh_ip_per_minute: 10
    http_send_user_per_minute: 300
```

`token_ttl` / `refresh_token_ttl` 使用 protobuf Duration 的 `s` 后缀；不要写 `24h`。生产用 32+ 字节随机 `jwt_secret`，并设置 `NONOKA_ENV=production` 让 gateway 拒绝已发布的 demo secret。

### `msgworker`

```yaml
msgworker:
  session_cache_ttl: 5s
  receipt_batch_size: 32
  receipt_batch_timeout: 0.01s
  group_batch_size: 16 # scale/perf: 32
  consumer_workers: 16
  consumer_inflight_per_worker: 256
  group_fanout_lanes: 4
  group_fanout_min_users: 250
  conversation_flush_interval: 0.1s # scale/perf: 1s
  conversation_queue_size: 10000
  conversation_workers: 4
```

这些旋钮控制持久化、群 fan-out lane 和 conversation summary 合并。调优前先读 [../operations/capacity.md](../operations/capacity.md) 和 [../design/hot-group-fanout.md](../design/hot-group-fanout.md)。

### `search`

```yaml
search:
  enabled: true
  backend: mongo # mongo | meilisearch
  url: "" # meilisearch 必填
  index: messages
  timeout: 5s
  max_content_bytes: 16384
  relay_interval: 1s
  relay_batch_size: 1000
```

`enabled=false` 时搜索 API 返回 `SEARCH_UNAVAILABLE`，Agent 不暴露 `search_messages`。详细后端选择见 [../design/search.md](../design/search.md)。

### `agent_worker`

```yaml
agent_worker:
  run_workers: 8
  batch_run_workers: 2
  run_timeout: 120s
  lease: 180s
  heartbeat: 45s
  queued_poll: 0.2s
  claim_batch_size: 16
  disable_fair_scheduler: false
  fair_heads_per_poll: 64
  fair_runs_per_agent: 4
  fair_starvation_threshold: 60s
  queue_metrics_interval: 10s
  sweep_interval: 30s
  max_attempts: 5
  dispatch_timeout: 10s
  im_http_url: http://127.0.0.1:8000
  bootstrap_agent_id: 1
  bootstrap_name: Nonoka Assistant
  bootstrap_model: deepseek-flash
```

`batch_run_workers: 0` 关闭 batch pool；`disable_fair_scheduler: true` 只用于回滚/诊断。模型本身来自 `model_catalog`，bootstrap 只用于 seed 第一行。

### `observability`

```yaml
observability:
  health_addr: ":8090"
  metrics_addr: ":8091"
  otlp_traces_endpoint: ""
```

- gateway：HTTP `:8000` 上的 `/healthz`、`/readyz`、`/metrics`、`/debug/pprof/*`。
- msgworker：`METRICS_ADDR` 或 `observability.metrics_addr`，默认 `0.0.0.0:18001`；scale/perf 用 `9001`。
- agent-worker：health `:8090`、metrics `:8091`。
- bot-worker：health `:8092`、metrics `:8093`。

## 4. 环境变量

### 组件 / profile secret 矩阵

| 组件 / profile | 必须配置的 secret |
| --- | --- |
| Gateway（IM-only） | `INTERNAL_PUSH_TOKEN`、`AGENT_SECRET_KEY`（即使不启动 Agent worker 也要配置：签名媒体 URL、Agent credential API 和 bot 凭据校验共用这把 key） |
| Gateway（full profile） | 同上，另加 `AGENT_WORKER_JWT_SECRET`、`BOT_SECRET_KEY`、provider key（按 `model_catalog.key_ref`） |
| MsgWorker | `INTERNAL_PUSH_TOKEN`（与 Gateway 相同） |
| AgentWorker | `INTERNAL_PUSH_TOKEN`、`AGENT_SECRET_KEY`、`AGENT_WORKER_JWT_SECRET` |
| BotWorker | `BOT_SECRET_KEY`；未设置时回退到 `AGENT_SECRET_KEY`，两者至少有一个 32+ 字节的值 |
| Migrate / 一次性任务 | 数据库/存储凭据；不需要 Agent/Bot secret |

所有 secret 至少 32 字节，生产环境用 `openssl rand -hex 32` 生成；`NONOKA_ENV=production` 会拒绝空值、仓库 demo 值和 `change-me` 占位符。网关、msgworker、agent-worker 必须共享同一个 `INTERNAL_PUSH_TOKEN`。

### 共享 secret / 身份

| 变量 | 作用 |
| --- | --- |
| `AUTH_JWT_SECRET` | 覆盖 `auth.jwt_secret`；生产未使用 YAML demo secret 时必须设置 32+ 字节随机值 |
| `INTERNAL_PUSH_TOKEN` | Gateway 内部 PushService 认证 |
| `AGENT_WORKER_JWT_SECRET` | agent-worker 调 IM HTTP API 的 JWT |
| `AGENT_SECRET_KEY` | Agent credential / MCP secret 加密 |
| `BOT_SECRET_KEY` | Bot token / webhook secret 加密 |
| `OPENFGA_API_URL` | OpenFGA endpoint |
| `OPENFGA_API_TOKEN` | OpenFGA API token |
| `OPENFGA_STORE_ID` / `OPENFGA_MODEL_ID` | 生产固定 store/model，关闭 auto-bootstrap |
| `AGENT_ADMIN_USER_IDS` | 逗号分隔的平台管理员 user id |
| `NONOKA_ENV=production` | 启用 fail-closed secret 校验 |

### 常用覆盖

| 变量 | 作用 |
| --- | --- |
| `GATEWAY_NODE_ID` / `GATEWAY_WS_ADDR` / `GATEWAY_GRPC_ADDR` | gateway 节点身份和对外地址 |
| `KAFKA_BROKERS` / `KAFKA_TOPIC` | Kafka 覆盖 |
| `METRICS_ADDR` | msgworker probe/metrics 地址 |
| `LOG_LEVEL` | `debug` / `info` / `warn` / `error` |
| `DB_MIGRATE` | 应用副本设为 `off`；迁移由一次性 migrate service 执行 |
| `SEARCH_BACKEND` / `MEILISEARCH_URL` / `MEILISEARCH_API_KEY` | 搜索后端 |
| `DEEPSEEK_API_KEY` | 默认 provider key；实际 key 名由 `model_catalog.key_ref` 决定 |
| `LLM_BOOTSTRAP_*` | 首次 seed 的 provider/base URL/model/key_ref |
| `OBSERVABILITY_METRICS_TOKEN` | 保护 `/metrics` |
| `OBSERVABILITY_PPROF_TOKEN` / `OBSERVABILITY_PPROF_DISABLED` | 保护/关闭 pprof |

Compose 变量（CPU/内存限制、Kafka partitions、Postgres 连接数等）见 [deploy/compose/.env.example](../../deploy/compose/.env.example)。

## 5. 生产配置检查

- `NONOKA_ENV=production`，并设置随机的 `auth.jwt_secret`（或环境变量 `AUTH_JWT_SECRET`，未使用 YAML demo secret 时必须设置）、`INTERNAL_PUSH_TOKEN`、`AGENT_WORKER_JWT_SECRET`、`AGENT_SECRET_KEY`、`BOT_SECRET_KEY`、`OPENFGA_API_TOKEN`。
- 固定 `OPENFGA_STORE_ID` / `OPENFGA_MODEL_ID`，关闭 `OPENFGA_AUTO_BOOTSTRAP`。
- `gateway.allowed_origins` 非空；pprof 有 token 或 disabled。
- PostgreSQL / PgBouncer 连接预算覆盖所有进程 pool。
- Kafka 生产至少 3 broker、RF=3、`min.insync.replicas=2`；demo 的 RF=1 不能用于生产。
- MongoDB 使用 replica set + `majority`（或明确的 durability profile）。
- Redis 使用 `noeviction` 风格策略；消息正文不在 Redis。
- 所有 provider key 通过 secret manager 注入，不写 YAML。
