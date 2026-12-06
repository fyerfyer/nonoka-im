# Perf gates 与 hardening drills runbook

本文是 1000 人群 fan-out / ACK gate、Kafka broker fault drill 和 Mongo P2P write benchmark 的操作手册。实测结果见 [reports/2026-12-perf-gates.md](reports/2026-12-perf-gates.md)。这些是 lab 工具，不改变默认 demo 拓扑或生产配置。

## 1. 场景

gate matrix 使用一个 1000 人群和 8 个 load-generator shard。每个 shard 连接自己的 token slice，发到同一个 group topic，所以 gateway/msgworker 看到的是一个 1000 人群。

| 场景        |            Rate | AUTO_ACK |                       预期 fan-out | 证明什么                           |
| ----------- | --------------: | -------- | ---------------------------------: | ---------------------------------- |
| `push-100k` |  0.1 msg/s/user | 0        | 100 msg/s × 1000 = **100k push/s** | fan-out 和 gateway notify lane     |
| `ack-100k`  |  0.1 msg/s/user | 1        |                  100k notify ACK/s | ACK/receipt control lane at 100k/s |
| `ack-50k`   | 0.05 msg/s/user | 1        |                   50k notify ACK/s | 低速率 soak + ACK                  |

**ACK 计数的注意事项：** Nonoka 暴露 `nonoka_gateway_messages_pushed_total`、`nonoka_gateway_receipt_dropped_total`、`nonoka_gateway_control_dropped_total`，但没有专门的 inbound notify-ACK counter。`AUTO_ACK=1` 时生成器每个 notify batch 回一个 `CMD_ACK_BATCH`，所以 scheduled fan-out rate 是 ACK-ingress 的估算。gate 检查：

- 生成器实际 scheduled 了目标 fan-out rate；
- gateway push counter 反映该 fan-out；
- 客户端观察到的 publish ACK 保持在 99% 以上；
- receipt/control drops 为 0；
- Kafka lag 回到 0。

不要把 ACK 数字说成服务端 ACK counter 测量；它是“delivered notifies 推导的 ACK ingress + zero dropped receipt/control frames”，raw snapshots 保留以便审计。

## 2. Lean perf stack

`make demo-perf` 是推荐栈。它只启动 `migrate`、`gateway-1`、`gateway-2`、`msgworker`、`nginx` 和必需基础设施（PostgreSQL、Redis、3 节点 MongoDB、Kafka、OpenFGA），不启动 `web`、`agent-worker`、`bot-worker`、`meilisearch`、`jaeger`：

```bash
make demo-perf            # MSG_WORKERS=3 默认
MSG_WORKERS=4 make demo-perf
KAFKA_CPUS=6 GATEWAY_CPUS=2 make demo-perf
make demo-perf-down
```

如果 `make demo-scale` 已经在跑，先 `make demo-perf-down` 或 `make demo-down`。显式 service 不会启动两次，但已经在跑的容器不会被自动替换。

资源默认值（都可用环境变量覆盖）：

| Service         | 默认 limit | Override         |
| --------------- | ---------: | ---------------- |
| Kafka           |      4 CPU | `KAFKA_CPUS`     |
| 每个 gateway    |      2 CPU | `GATEWAY_CPUS`   |
| 每个 msgworker  |      2 CPU | `MSGWORKER_CPUS` |
| 每个 Mongo 节点 |    1.5 CPU | `MONGO_CPUS`     |
| PostgreSQL      |    1.5 CPU | `POSTGRES_CPUS`  |
| Redis           |    0.5 CPU | `REDIS_CPUS`     |
| nginx           |      1 CPU | `NGINX_CPUS`     |

栈使用 `configs/config.perf.yaml`（通过 `IM_CONFIG` 选择；scale 默认仍是 `config.scale.yaml`）。相对 scale 配置，perf：

- 保持 scale 端口和 2-gateway dispatch 拓扑；
- 保持 durability：Kafka `required_acks: all`、Mongo `write_concern: majority`；
- 关闭 message search，移除 Meilisearch 依赖和 search-only Mongo indexes/relay；
- `msgworker.group_batch_size` 32、`conversation_flush_interval` 1s。

3-broker Kafka RF=3 是独立的 HA/fault profile（`deploy/compose/kafka-ha.yml`、`scripts/fault-kafka.sh`）。本 gate 默认单 broker lean 栈；不要把 RF=1 和 RF=3 结果混在一起。

## 3. 前置条件

- 运行 `make demo-perf`（推荐）、`make demo-scale`、`make demo-cluster` 或等价 2-gateway 栈，consumer group 为 `msgworker-group`。
- 两个 gateway 的 `/metrics`（`8001`、`8002`）和每个 msgworker 的 metrics。脚本会自动发现容器；否则设置 `METRICS_URLS`。
- Docker 可发现的 Kafka 容器用于 lag gate。自动发现不对时设置 `KAFKA_CONTAINER` / `KAFKA_BOOTSTRAP`（容器内通常是 `localhost:19092`）。
- 1000 个 token。Token setup 在测量窗口外；JWT TTL 约 1 小时，脚本默认重新生成超过 55 分钟的 token。
- 足够运行 8 个 load-generator 进程的宿主 CPU。生成器在 service CPU limit 之外运行。

## 4. 运行

```bash
make loadtest   # 可选；perf-gates 会在 stale 时构建 bin/loadtest

./scripts/perf-gates.sh

# 复用 cached tokens，只跑一个场景
SCENARIOS=push-100k SKIP_SETUP=1 ./scripts/perf-gates.sh

# 直接打两个 gateway（绕过 nginx）+ 显式 metrics
GATEWAYS='ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws' \
BASE_URL='http://127.0.0.1:8001' \
METRICS_URLS='gw1=http://127.0.0.1:8001/metrics,gw2=http://127.0.0.1:8002/metrics' \
./scripts/perf-gates.sh

# Lean stack + 每个场景 CPU profile
make demo-perf
PROFILE=1 ./scripts/perf-gates.sh

# 只打印计划，不构建/连接/压测
DRY_RUN=1 ./scripts/perf-gates.sh
```

`BASE_URL`/`WS_URL` 默认 nginx `:18000`；这样 token/group setup 走一个 HTTP endpoint，同时压两个 gateway。脚本在第一个场景前创建一个 group，所有场景复用同一个 topic。

## 5. CPU profile

`PROFILE=1` 用 Docker 发现 gateway/msgworker 容器，并为每个场景通过现有 pprof listener（gateway `:8000`、msgworker `:9001`）启动后台 CPU profile：

```bash
PROFILE=1 PROFILE_SECONDS=30 ./scripts/perf-gates.sh
```

pprof 采样窗口是服务端的（`/debug/pprof/profile?seconds=N`）；profile 与 load generator 并发运行。每个 measured run 前后脚本会 snapshot 容器 cgroup `cpu.stat`（`nr_throttled` / `throttled_usec`）。产物在场景 metrics 目录：

```text
push-100k/metrics/profiles/          PROFILE=1: 每个容器一个 .pprof
push-100k/metrics/cgroup/before/     PROFILE=1: 每个容器一个 .cpu.stat
push-100k/metrics/cgroup/after/
```

Profiling 是 best-effort：缺少 pprof endpoint 或 cgroup 文件只产生 warning 和 `.failed` marker，不会让 gate 失败。它需要 Docker 和未禁用的 pprof（`OBSERVABILITY_PPROF_DISABLED` 未设置）；`DRY_RUN=1` 不碰 Docker。

## 6. 输出

`test/loadtest/reports/perf-gates-YYYYMMDD-HHMMSS/`（本地证据，不随仓库提交）：

```text
summary.json                    overall pass/fail + per-scenario summaries
summary.md                      human-readable matrix
push-100k/
  loadtest.log                  loadtest-group.sh stdout/stderr
  loadtest/shard-*.json         per-shard reports
  loadtest/aggregate.json       summed sends/ACKs/latencies
  metrics/before/*.prom         gateway + msgworker snapshots
  metrics/after/*.prom
  metrics/profiles/*.pprof      PROFILE=1: 30s CPU profiles
  metrics/cgroup/before/*.cpu.stat
  metrics/cgroup/after/*.cpu.stat
  summary.json / summary.md     gates, deltas, failures
ack-100k/...
ack-50k/...
metrics/probe/                  preflight endpoint capture
```

## 7. Gate thresholds

默认值在 `scripts/perf-gates.sh`，可用环境变量覆盖。

| Gate                               | 默认              | 来源                                             |
| ---------------------------------- | ----------------- | ------------------------------------------------ |
| Scheduled fan-out rate             | `target × 0.98`   | aggregate `total_sent × active_users / duration` |
| Sent deficit                       | ≤ 1.0%            | aggregate `sent_deficit_pct`                     |
| Publish ACK ratio                  | ≥ 99.0%           | aggregate `ack_ratio_pct`                        |
| Active users                       | ≥ 99% of 1000     | aggregate `active_users`                         |
| Client failures                    | 0                 | aggregate send/connect/auth failures             |
| Gateway push delta                 | ≥ expected × 0.98 | `nonoka_gateway_messages_pushed_total`           |
| Gateway publish/ACK delta          | ≥ sent × 0.98     | `nonoka_gateway_messages_published_total`        |
| Msgworker consumed/processed       | ≥ sent × 0.98     | `nonoka_msgworker_messages_*_total`              |
| Gateway push/control/receipt drops | 0                 | gateway drop counters                            |
| Msgworker push drops               | 0                 | `nonoka_msgworker_push_dropped_total`            |
| DLQ                                | 0                 | `nonoka_msgworker_kafka_dlq_total`               |
| Kafka lag                          | 0                 | `kafka-consumer-groups --describe`               |

任一选中场景失败，脚本非零退出；所有场景仍会跑完，方便比较矩阵。

## 8. Kafka broker fault drill

拓扑和 app wiring 见 [deploy/compose/KAFKA_HA.md](../../deploy/compose/KAFKA_HA.md)。

```bash
docker compose -p nonoka-im-kafka-ha -f deploy/compose/kafka-ha.yml up -d

# 把 IM 栈指向 kafka-ha-*:19092（见 KAFKA_HA.md）。
# 然后，在 load 运行中或 REUSE_LOADTEST=1 时：
REUSE_LOADTEST=1 \
METRICS_URLS='gw1=http://127.0.0.1:8001/metrics,gw2=http://127.0.0.1:8002/metrics' \
./scripts/fault-kafka.sh
```

脚本要求：

- topic 是 RF=3 且 `min.insync.replicas>=2`；
- kill 前 loaded topic/group 有活动；
- 目标容器确实 down；
- consumer group 回到 `Stable` 且 lag 0（`REQUIRE_REBALANCE=1` 时观察到 rebalance）；
- gateway/msgworker drop 和 DLQ delta 为 0；
- core publish/push/processed counters 增加；
- 必需的 `/metrics` endpoint 已抓取。

broker kill 用 `docker kill`（SIGKILL）。脚本临时 suspend 容器 restart policy，避免 Docker 在恢复前自动拉起；之后 restart 并恢复 policy。

Drill 状态：当前没有随工具提交的实测结果。跑完后把日期/commit、topic/partition/RF/min ISR、consumer group/member、killed broker、recovery time、counter delta 和 pass/fail 写到 report。

限制：单宿主 3 broker 只抵抗 broker 进程 kill，不抵抗宿主故障；一次 drill 不证明 multi-AZ 或磁盘丢失恢复。

## 9. Mongo P2P inbox write benchmark

`cmd/mongo-bench` 隔离 `saveP2P` 的存储形状：一条消息变成两个 inbox document，在一个 unordered `InsertMany` 中写入，使用生产 inbox indexes：

- `inbox_unique` — `(user_id, topic, topic_seq)`，unique；
- `inbox_topic_seq` — `(topic, topic_seq desc)`；
- `inbox_client_msg_id_dedup` — `(user_id, client_msg_id)`，unique partial；
- optional `inbox_topic_time` with `-search-index`。

它创建 `nonoka_mongo_bench_*` 数据库，写 synthetic users/topics，stdout 打印 JSON，最后 drop database。不会写真实用户；除非有 benchmark prefix 或 `-force-cleanup`，否则拒绝 drop 显式 `-db`。

```bash
MONGO_URI='mongodb://127.0.0.1:27017/?replicaSet=rs0' \
  go run ./cmd/mongo-bench -writers 48 -duration 30s -write-concern majority \
  -out /tmp/mongo-bench-48.json

MONGO_URI='mongodb://127.0.0.1:27017/?replicaSet=rs0' \
  go run ./cmd/mongo-bench -writers 96 -duration 30s -write-concern majority \
  -out /tmp/mongo-bench-96.json
```

也可以比较 `majority_jfalse` / `w1` 的延迟/durability 权衡（不是生产建议）：

```bash
go run ./cmd/mongo-bench -writers 96 -duration 30s -write-concern majority_jfalse
go run ./cmd/mongo-bench -writers 96 -duration 30s -write-concern w1
```

Flags：`-uri`、`-db`、`-collection`、`-writers`、`-duration`、`-warmup`、`-write-concern`、`-msg-size`、`-user-base`、`-cleanup`、`-search-index`、`-max-pool-size`、`-op-timeout`、`-out`。`MONGO_URI` 提供默认 URI；默认 pool 是 `max(100, writers+16)`。

输出字段：`messages_per_sec`、`documents_per_sec`、`errors`、`error_rate_pct`、`latency_ms.{p50,p95,p99,p99_9,max,mean}`。percentile 是 2% 宽 latency bucket 的上界，最多少 2%；`latency_ms.bucket_relative_error` 记录这个误差。写错误、中断或 cleanup 失败会非零退出。

## 10. 记录新结果

从 `summary.json` 复制 offered rate、expected/actual gateway push/s、sent、publish ACK %、P99 latencies、drops、DLQ、lag 和 pass/fail。不要从不同宿主或 durability profile 复制数字。

同时记录：

- host、CPU、内存、磁盘、kernel；
- Docker CPU limits 和 `configs/*.yaml`；
- commit SHA 和 measured duration；
- raw report 目录（本地证据，不提交），例如 `test/loadtest/reports/perf-gates-20261201-002136/`。

新报告放 [reports/](reports/)，并在 [README.md](README.md) 索引。

## 11. 工具验证

```bash
go build ./cmd/mongo-bench
bash -n scripts/fault-kafka.sh scripts/perf-gates.sh scripts/lib/benchlib.sh
docker compose -f deploy/compose/kafka-ha.yml config --quiet
DRY_RUN=1 ./scripts/fault-kafka.sh
DRY_RUN=1 ./scripts/perf-gates.sh
```

Lean stack / profiling 改动还应检查：

```bash
DRY_RUN=1 PROFILE=1 ./scripts/perf-gates.sh
docker compose -f docker-compose.scale.yml config --quiet
docker compose -f docker-compose.scale.yml --profile pgbouncer config --quiet
make -n demo-perf
```

`make -n demo-perf` 应只列出 `migrate gateway-1 gateway-2 msgworker nginx`（加 `--scale msgworker`）；`docker compose config` 应确认 `/data/conf/config.perf.yaml` 和 lean CPU limits。依赖闭包里不应出现 web/agent/bot worker、Meilisearch 或 Jaeger。
