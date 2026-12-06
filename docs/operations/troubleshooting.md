# 故障排查

先看健康检查和日志，再按服务分层排查。命令默认在仓库根目录执行。

## 1. 启动与端口

### `make demo` 起不来

- 先 `make demo-down`，再 `make demo`；demo/scale/cluster 共用部分宿主端口。
- 看具体服务：`docker compose -f docker-compose.yml ps`。
- 看日志：`docker compose -f docker-compose.yml logs --tail=200 <service>`。
- 首次构建需要 Go module proxy 和 npm registry；网络失败时设置 `GOPROXY` / `npm_config_registry`。
- 端口冲突：用 `NONOKA_HTTP_PORT`、`NONOKA_GRPC_PORT`、`NONOKA_WEB_PORT`、`NONOKA_POSTGRES_PORT` 覆盖。

### `Failed to fetch` / `ERR_CONNECTION_REFUSED`

- 确认后端监听 `127.0.0.1:8000`：`curl -i http://127.0.0.1:8000/healthz`。
- 确认前端 `NEXT_PUBLIC_API_BASE_URL` 指向浏览器可达的地址，不是容器内 hostname。
- 生产检查 `gateway.allowed_origins` / CORS。

## 2. 认证与 OpenFGA

- `401 UNAUTHORIZED`：JWT 缺失/过期；用 `/v1/auth/refresh` 轮换。
- `403 FORBIDDEN`：OpenFGA 没有 tuple，或 topic/资源不属于该用户。
- OpenFGA 起不来：`docker compose -f docker-compose.yml logs openfga openfga-migrate openfga-ready`。
- 开发环境确认 `OPENFGA_API_URL`、`OPENFGA_API_TOKEN`、`OPENFGA_AUTO_BOOTSTRAP=true`。
- 生产确认固定的 `OPENFGA_STORE_ID` / `OPENFGA_MODEL_ID`，并关闭 auto-bootstrap。
- 平台管理员：`AGENT_ADMIN_USER_IDS` 只在 gateway 启动时写入；改完要重启 `nonoka-im`。

## 3. Kafka

- `msgworker` readiness 失败：看 `/readyz` 的 error 和 Kafka broker 健康。
- topic 不存在：demo 允许 auto-create；scale/cluster 由 `kafka-init` 创建。手动创建：

```bash
docker exec nonoka_kafka kafka-topics \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic im-messages \
  --partitions 3 --replication-factor 1
```

- consumer lag 不降：先看 `nonoka_msgworker_kafka_lag` 是否仍新鲜（`kafka_lag_last_success_age_seconds` 超过 60s 时 lag 不可信），再看 `messages_consumed`、`messages_processed`、`last_processed_age_seconds`、`inflight_messages`、`commit_pending`、`last_commit_age_seconds`、Mongo/Postgres 延迟。fetch、handler、commit 停滞的判定和恢复脚本见 [observability.md](observability.md#41-msgworker-消费停滞-runbook)。
- msgworker 消费停滞但 Pod 仍 Ready：确认 `kafka_transient_retry_total` 和 `kafka_dlq_write_failures_total` 没有增长，再运行 `./scripts/msgworker-recover.sh`（默认 dry-run）；确认候选后用 `--execute`。脚本有 30m 冷却和 6h/3 次预算，不会修改 Kafka offset。
- DLQ 增长：看 `nonoka_msgworker_kafka_dlq_total`、`kafka_transient_retry_total`、`kafka_dlq_write_failures_total`、日志里的 message key/offset；transient 类可 replay，poison 类留在 DLQ。
- rebalance 频繁：检查 consumer group 成员是否 OOM/超时，Kafka broker 是否健康。

## 4. MongoDB

- `no reachable servers` / replica set 未初始化：demo compose 会自动 init；手动运行时确认 `rs.status()`。
- `majority` 写入慢：检查 replica lag、磁盘 IOPS、WiredTiger cache；benchmark 用 `cmd/mongo-bench`。
- 重复消息/seq 异常：确认没有旧 msgworker 和新 msgworker 同时运行（两套 allocator 会发相同 seq）；启动 backfill 必须先完成。
- 搜索索引 backlog：看 `nonoka_search_index_*`，必要时 `make search-reindex`。

## 5. Redis

- 连接失败：确认 `data.redis.mode` 和 `addr`/`addrs`/`master_name` 匹配部署。
- `READONLY` / cluster redirect：确认 Redis Cluster 模式，Lua/hash tag 兼容。
- session 丢失导致频繁重新登录：检查 `noeviction` 策略、内存和 eviction 指标。
- Snowflake node lease 丢失：msgworker 会 fail closed 停止生成 ID；检查 Redis 可用性和 lease TTL。

## 6. Agent

- Agent 不回复：
  - 看 `agent_runs.status`、`error_code`、`agent_run_steps`。
  - 看 `agent-worker` 日志和 provider metrics（429/5xx/circuit）。
  - 确认 `model_catalog` 有 enabled+curated 模型，`key_ref` 对应环境变量已注入。
- `model catalog is empty`：配置 `LLM_BOOTSTRAP_*` 或在 `/admin` 创建模型。
- `waiting_approval` 卡住：检查 `GET /v1/agent-approvals?status=pending`，批准/拒绝后 run 会重新入队。
- 工具一直失败：看 MCP server 健康、per-user connection、SSRF guard、工具策略 `auto|ask|deny`。
- 队列堆积：看 `nonoka_agent_queue_oldest_age_seconds_by_class`、`starvation_total`、`claim_batch_size`；确认 provider 没有限流。
- run 卡 running：sweeper 会回收 stale run；检查 `lease`/`heartbeat` 和 worker 是否崩溃。

## 7. 搜索

- `SEARCH_UNAVAILABLE`：`search.enabled=false` 或后端未配置；IM 收发不受影响。
- Meilisearch 连接失败：确认 `MEILISEARCH_URL`、`MEILISEARCH_API_KEY`、网络和 index。
- 搜索结果缺消息：看 `search_index_pending/failed`，确认 outbox relay 在跑；必要时 `make search-reindex`。
- 搜索结果越权：这是 bug；搜索 API 必须先按 topic 授权，不能只靠前端过滤。

## 8. Bot / Webhook

- Webhook 投递失败：看 `/v1/bots/{id}/deliveries`、`bot_deliveries.last_error`、`bot-worker` 日志。
- 签名失败：确认 `BOT_SECRET_KEY` 在 gateway 和 bot-worker 一致；按 Bot Protocol v1 验签。
- SSRF/私网拒绝：默认 deny-by-default；本地开发需要显式允许。
- 重复投递：按 `(bot_id, event_id)` 幂等；客户端应支持 duplicate delivery。

## 9. 观测与性能

- `/metrics` 401：设置 `OBSERVABILITY_METRICS_TOKEN` 后，Prometheus 要带 Bearer 或 `X-Observability-Token`。
- pprof 403/404：生产可能禁用了 pprof；用 `OBSERVABILITY_PPROF_TOKEN` 或 `OBSERVABILITY_PPROF_DISABLED=1` 明确配置。
- 压测结果不可比：检查 commit、host、CPU limit、Kafka RF/partitions、Mongo write concern、search on/off；方法见 [../benchmarks/README.md](../benchmarks/README.md)。
- CPU 高但吞吐低：先看 cgroup throttle、Mongo/Postgres 延迟、nginx/负载均衡，再看 Go pprof。

## 10. 收集诊断信息

```bash
git rev-parse HEAD
docker compose -f docker-compose.yml ps
docker compose -f docker-compose.yml logs --tail=500 nonoka-im msgworker agent-worker bot-worker
curl -fsS http://127.0.0.1:8000/healthz || true
curl -fsS http://127.0.0.1:8000/readyz || true
curl -fsS http://127.0.0.1:8000/metrics | head -100 || true
```

报告问题时附上：commit、部署拓扑、复现步骤、相关日志（脱敏）、`/readyz` 输出、metrics 快照。不要附 provider key、token、私钥或消息正文。
