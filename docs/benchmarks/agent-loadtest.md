# Agent 端到端压测

`cmd/agent-load` 是 Agent 平台的 public-API 压测工具：注册 IM 用户、创建并发布 Agent、向 Agent bot 发 P2P 消息，并测量从发送尝试到 WebSocket 收到 terminal run event 的时间。它只使用 `pkg/sdk`，不直接读 PostgreSQL/MongoDB/Redis/Kafka。

`scripts/agent-replica-matrix.sh` 驱动这个生成器，改变 `agent-worker` replica 数，并为每个组合保存 JSON report 和 raw per-worker metrics。

## 1. 前置条件

- 一个暴露 HTTP + WebSocket API 的运行栈。
- Agent runtime 已配置。为了零模型成本、可重复，用 fake runtime：

```bash
AGENT_FAKE_RUNTIME=1 AGENT_FAKE_RUNTIME_DELAY=150ms \
  AGENT_WORKER_REPLICAS=2 \
  make demo-scale
```

- 一个 seeded model catalog。`agent-worker` 启动时会从 `LLM_BOOTSTRAP_*` seed 第一行；生成器选择第一个 enabled、curated 模型（优先 `supportsTools`）。没有模型时 setup 会明确报 `model catalog is empty`。
- Go 1.25。

scale Postgres 要允许 replica pool。8 个 agent worker 的直连 pool 总量约 520（2 gateway × 50、3 msgworker × 50、8 agent × 30、bot × 30），matrix 默认把 `POSTGRES_MAX_CONNECTIONS` 提到 800。`REUSE_STACK=1` 时也要用同样的值或 PgBouncer，否则 8-replica 行会卡在数据库连接上限，而不是 Agent 吞吐。

scale 栈端口：

| 端点                | 地址                     |
| ------------------- | ------------------------ |
| nginx HTTP API      | `http://127.0.0.1:18000` |
| gateway-1 WebSocket | `ws://127.0.0.1:8001/ws` |
| gateway-2 WebSocket | `ws://127.0.0.1:8002/ws` |

单机 demo 暴露 `http://127.0.0.1:8000` 和 `ws://127.0.0.1:8000/ws`，也是生成器默认值。

## 2. 快速开始

单 gateway（默认 32 users、0.5 msg/s/user、30s）：

```bash
go run ./cmd/agent-load
```

scale 栈 + shared agent：

```bash
go run ./cmd/agent-load \
  -base-url http://127.0.0.1:18000 \
  -gateways ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws \
  -users 32 -hot-agents 1 -rate 0.5 -duration 30s \
  -out /tmp/agent-load.json
```

JSON report 写 `-out`；进度写 stderr。`-json` 把同一份 report 打到 stdout（便于脚本），仍会写 `-out`。不带 `-json` 时 stdout 是 human-readable summary。

## 3. Setup 与 state reuse

每次正常 run：

1. 注册 + 登录 `-users` 个新用户（`agentload-<timestamp>-<index>`）。
2. 列出模型并选一个（`-model-id` 可覆盖）。
3. 创建并发布 Agent。
4. 把所有非 owner 用户 share 给 shared Agent；agent worker 会重新检查 actor 的 `can_use`，hot-agent run 需要这一步。
5. 为每个用户构造一个 P2P topic：`p2p_<userID>_<botUserID>`。
6. 每个用户连一个 WebSocket gateway，开始测量窗口。

注册/登录和 Agent 创建在测量窗口外。要分离 setup 或复用 pool：

```bash
go run ./cmd/agent-load -setup-only -users 32 -state-file /tmp/agent-state.json
go run ./cmd/agent-load -users 32 -state-file /tmp/agent-state.json \
  -rate 0.5 -duration 30s
```

state file 包含 access token，权限 `0600`。JWT TTL 通常 1 小时；过期 state 会导致 connect/auth 失败。state 与签发栈的 JWT secret 绑定，不能跨部署复用。

## 4. Flags

| Flag                 | 默认                     | 含义                                                             |
| -------------------- | ------------------------ | ---------------------------------------------------------------- |
| `-base-url`          | `http://127.0.0.1:8000`  | HTTP API（auth/models/agents/sends）                             |
| `-gateways`          | `ws://127.0.0.1:8000/ws` | 逗号分隔的 WebSocket gateway；用户按 phase 轮转                  |
| `-users`             | `32`                     | 负载用户数                                                       |
| `-agents`            | `0`                      | 创建的总 Agent 数；`>0` 覆盖 `-hot-agents`，round-robin 分配     |
| `-hot-agents`        | `1`                      | shared Agent 数；`0` 或 `>= users` 表示每用户一个 Agent          |
| `-rate`              | `0.5`                    | 每用户每秒消息数；绝对 deadline，missed tick 跳过并计数          |
| `-duration`          | `30s`                    | 测量窗口                                                         |
| `-warmup`            | `5s`                     | 测量前流量；结束后重置 counters/latencies/correlation            |
| `-cooldown`          | `5s`                     | 测量后保持连接，让 late terminal event drain                     |
| `-password`          | `pass123456`             | 生成用户密码                                                     |
| `-model-id`          | `0`                      | model catalog ID；0 选第一个 enabled curated，优先 supportsTools |
| `-setup-concurrency` | `4`                      | register/login、agent create/publish/share、WS connect 并发      |
| `-out`               | empty                    | JSON report 路径                                                 |
| `-state-file`        | empty                    | 复用 setup state；`-setup-only` 写入                             |
| `-setup-only`        | `false`                  | 只做 setup 并退出；需要 `-state-file`                            |
| `-json`              | `false`                  | stdout 打印 compact JSON                                         |

`-agents` / `-hot-agents`：

- `-agents 0 -hot-agents 1`（默认）：user 0 拥有一个 published agent，share 给其他用户；所有用户发同一个 bot。
- `-agents 0 -hot-agents 4`：四个 Agent，用户 round-robin。
- `-agents 0 -hot-agents 0` 或 `>= users`：每用户一个 Agent。
- `-agents N`：创建 N 个 Agent，round-robin 分配。

hot shared agent 会受该 Agent 的服务端配额限制。32 users × 0.5 msg/s × 30s 大约 480 measured runs，加上 warmup；有些部署的 per-agent daily run quota 低于这个值。大 hot-agent 测试前用 per-user agents（`-hot-agents 0`）或提高 quota。

## 5. 关联与延迟

每个用户一个 SDK client、一个 WebSocket 连接、一个 `Realtime.SubscribeWithBuffer` channel。发送用 `Messages.SendText`；SDK 生成 idempotency key，返回的 durable message ID 是 trigger message ID。

事件循环按 `(userID, RunEvent.TriggerMsgID)` 匹配 terminal event。延迟从 scheduled send attempt 开始，到本地观察到 terminal event 结束。如果 terminal event 在 `Messages.Send` 返回 trigger ID 之前到达（send receipt 和 run event 共用 socket），会短暂 hold，等 send 完成后匹配。

只统计 terminal events（`completed`/`failed`/`cancelled`）。Heartbeats、deltas、tool events 和未知 trigger ID 忽略。生成器依赖 live WebSocket；没有 terminal event 的发送计为 timeout，不会从 replay 恢复。

## 6. 拆解端到端延迟

`latency_ms` 覆盖发送尝试之后的所有阶段；用服务端 Prometheus histogram 定位：

| 阶段 | Series | 进程 |
| --- | --- | --- |
| Outbox row created -> Kafka publish | `nonoka_agent_outbox_publish_age_seconds` | msgworker |
| IM message timestamp -> `agent_runs` row | `nonoka_agent_worker_dispatch_event_age_seconds{class}` | agent-worker dispatcher |
| Run created -> claimed | `nonoka_agent_queue_wait_seconds{class}` | agent-worker executor |
| Claimed -> terminal event | `nonoka_agent_worker_run_duration_seconds{class}` | agent-worker executor |

`dispatch_event_age_seconds` 包含 IM 持久化、Mongo outbox relay 和 `agent-events` consumer；这是只加 replica 不能修复的上游延迟。`outbox_publish_age_seconds` 隔离 relay 本身。两者都跳过缺失/未来 timestamp，只观察成功创建/发布的记录。

四个 histogram 都是 per-process cumulative。matrix run 必须比较 pre-window 和 post-window scrape，不能把 post-window 样本当该组合结果。脚本会写两次 scrape 和 `*-metrics-delta.json`。

Gateway Kafka producer 会从 active span 加 W3C `traceparent`；msgworker 从该 header 启动 `im.persist` / `im.persist_batch` child span，agent outbox event 复制 msgworker span context，所以 Jaeger 能看到 gateway -> Kafka -> msgworker -> agent dispatch 的完整 trace。

## 7. 读 report

| 字段 | 含义 |
| --- | --- |
| `users` | WebSocket 连接成功的用户；`configured_users` 是请求数 |
| `agents` | 活跃用户实际使用的 Agent 数；`agent_count` 是创建数 |
| `hot_agents` | setup topology 的 effective shared-agent pool；0 表示 per-user 或 `-agents` 模式 |
| `rate` / `duration` | 请求的 per-user rate 和实际测量秒数 |
| `sent` | 返回 durable trigger message ID 的发送 |
| `send_errors` | 失败发送，包括没有 trigger ID 的发送 |
| `runs_completed` / `runs_failed` / `runs_cancelled` | 测量窗口内观察到的 terminal run events |
| `timed_out` | cooldown 后仍 pending、没有 terminal event 的发送 |
| `throughput_per_sec` | completed runs / 实际测量秒数 |
| `latency_ms` | send attempt -> terminal event：`count/mean/min/p50/p95/p99/max`；failed/cancelled 也算 terminal |
| `send_latency_ms` | HTTP send/accept latency；小但 `latency_ms` 大，说明延迟在 IM dispatch 或 agent worker |
| `pending_at_end` | 测量窗口关闭时 sent 但未 completed 的队列深度 |
| `pending_peak` | 窗口内最高队列深度；持续上升说明客户端跑过 worker |
| `skipped_ticks` | 用户发送循环落后而跳过的 tick |
| `connect_errors` | 打开/认证 WebSocket 失败的用户 |
| `run_tokens` | terminal event 报告的总 token（fake runtime 下为 0） |
| `timestamps` | start/warmup/measured/finish 时间 |

干净的 fake-runtime run 通常 `send_errors=0`、`timed_out=0`，延迟接近 `AGENT_FAKE_RUNTIME_DELAY` + queueing。

## 8. Replica matrix

`scripts/agent-replica-matrix.sh` 启动（或复用）`AGENT_FAKE_RUNTIME=1` 的 scale 栈，设置 `KAFKA_AGENT_EVENT_PARTITIONS` 和 `AGENT_WORKER_REPLICAS`，每个 replica 数跑一次生成器。

```bash
# 默认 replicas "2 4 8"，64 partitions，32 users @ 0.5 msg/s，30s
./scripts/agent-replica-matrix.sh

# 更大矩阵；每用户一个 agent，两个 partition 数
REPLICAS="2 4 8 16" PARTITIONS="64 128" USERS=64 RATE=1 DURATION=60s \
  ./scripts/agent-replica-matrix.sh

# 保留栈
KEEP=1 ./scripts/agent-replica-matrix.sh
```

matrix 默认 `HOT_AGENTS=0`（每用户一个 Agent），避免单 Agent daily-run quota 限制 replica 比较。设 `HOT_AGENTS=1`（并提高部署 quota）才测 hot shared-agent 路径。

`REQUIRE_LAG_ZERO` / `REQUIRE_QUEUE_IDLE` 默认 1：gate 超时会失败，而不是静默测量 backlog。只有诊断 run 才设为 0，并在报告里标注。`LAG_WAIT_TIMEOUT` / `QUEUE_DRAIN_TIMEOUT` 限制 gate 等待；busy/stuck queue 需要更长 timeout 或显式 reset。

Kafka CLI 发现顺序：容器内 `kafka-consumer-groups`、`kafka-consumer-groups.sh`、`/opt/kafka/bin/kafka-consumer-groups.sh`，bootstrap 先 `kafka:19092` 再 `localhost:19092`。不同拓扑用 `KAFKA_CONTAINER` / `KAFKA_BOOTSTRAP` 覆盖。

环境变量：`REPLICAS`、`PARTITIONS`、`USERS`、`RATE`、`DURATION`、`WARMUP`、`COOLDOWN`、`HOT_AGENTS`、`AGENTS`、`AGENT_FAKE_RUNTIME_DELAY`、`BASE_URL`、`GATEWAYS`、`MSG_WORKERS`、`AGENT_EVENTS_GROUP`、`KAFKA_CONTAINER`、`KAFKA_BOOTSTRAP`、`SETUP_CONCURRENCY`、`LAG_WAIT_TIMEOUT`、`QUEUE_DRAIN_TIMEOUT`、`REQUIRE_LAG_ZERO`、`REQUIRE_QUEUE_IDLE`、`SETTLE_SECS`、`OUT_DIR`、`KEEP`、`REUSE_STACK`、`BUILD`、`POSTGRES_MAX_CONNECTIONS`。

输出目录 `test/loadtest/reports/agent-matrix-YYYYMMDD-HHMMSS/`（本地证据，不随仓库提交）：

- `replicas-<n>-partitions-<p>.json` — 每个组合的生成器 report。
- `...log` — 生成器 stderr/stdout。
- `...-metrics-before-<container>.txt` / `...-metrics-after-<container>.txt` — 每个 agent-worker/msgworker 的 raw `/metrics`。
- `...-metrics-delta.json` — 每个 `nonoka_*` series 的 `after - before`；summary 只能用这个作为 worker counter 来源。
- `...-queue-before.txt` / `...-queue-at-end.txt` / `...-queue-after.txt` — queued/running/waiting_approval 和 oldest age；`after` 必须 zero queued/running。
- `...-consumer-group.txt` — 后置 drain 的 consumer group 描述。
- `summary.md` — generator 结果 + server-side delta table。
- `environment.txt` — 精确 matrix 输入。

脚本退出时默认 `docker compose down -v`，除非 `KEEP=1`。`REUSE_STACK=1` 只用于刻意复用运行中的栈，不会 teardown。delta 中出现 counter reset（worker 中途重启）会在 summary 标记；重跑该组合。

2026-12-03 的干净 2/4/8 结果见 [reports/2026-12-agent-replica-matrix.md](reports/2026-12-agent-replica-matrix.md)。

## 9. 限制

- **Fake runtime 不是模型 benchmark。** 它跳过 LLM 调用，只隔离 queue/claim/stream/worker 行为，不代表 provider latency/token throughput/cost。
- **本地 lab 数字不是生产 SLA。** 单 Docker host、共享 CPU、容器网络、单 generator、单 broker 都在测量路径里。只比较同宿主、同 run 的行。
- **单 generator 进程。** 高用户数/高 fan-out 时生成器自己（WebSocket 解析、JSON、GC）会先成瓶颈。看 `skipped_ticks`、`send_errors`、timestamps；更大规模要分 shard。
- **只依赖 live WebSocket。** Terminal event 是 transient；丢失会记 `timed_out`，不会从 HTTP replay 恢复。
- **Partitions 限制并行度。** replica 超过 `PARTITIONS` 会有 worker idle；matrix 会警告。
- **配额仍生效。** hot shared-agent 受部署的 agent concurrency/daily-run quota 限制；per-user agents 分散成本，是 matrix 默认。长/高速 run 也可能在窗口结束前撞 per-user daily run/token quota。
- **JWT TTL。** 复用 state file 超过 access token TTL 会 connect 失败；重跑 setup。
- **端到端包含 IM dispatch。** 高消息速率下，观察到的延迟可能由 `im-messages` 消费、Mongo `agent_event_outbox` relay 或 `agent-events` consumer 主导。先比较 `send_latency_ms`、`nonoka_agent_outbox_publish_age_seconds`、`nonoka_agent_worker_dispatch_event_age_seconds`、`nonoka_agent_queue_wait_seconds`，再判断 agent worker pool 是否是瓶颈。
- **Cumulative metrics 需要 baseline。** 所有 worker counter/histogram 都是容器生命周期累计；必须减 pre-window scrape。matrix 写 `*-metrics-delta.json` 并标记负 delta（worker restart）为污染。
- **Queue drain 是实验的一部分。** pre/post 都达到 lag 0 和 zero queued/running 才算有效；gate timeout 时要修 backlog 或加 timeout 重跑。`waiting_approval` 不计入 gate，但仍显示在 queue snapshot。
