# AGENT_REFACTOR — Agent 高并发与横向扩展

> Status: archived (2026-12)。这是一份历史重构计划，不代表当前代码。当前架构见 [../architecture.md](../architecture.md)，Agent 运行时见 [../design/agent-runtime.md](../design/agent-runtime.md)。索引见 [README.md](README.md)。

Last updated: 2026-12-02  
Scope: `cmd/agent-worker`、`internal/agent`、`internal/realtime`、`internal/gateway`、`internal/llm`、`pkg/sdk`、`pkg/botsdk`、Kafka / PostgreSQL / Redis / OpenFGA / MCP 相关部署

---

## 0. 结论摘要

Agent 子域现在已经具备“多副本运行”的基础：

- Kafka consumer group 共享触发事件；
- `agent_runs` 用 PostgreSQL claim + attempt fence 保证单 winner；
- batch claim 使用 `FOR UPDATE SKIP LOCKED`；
- sweeper 使用 PG advisory lock 选 leader；
- reply reconciler 幂等；
- run event streaming 已做 per-user batch、Gateway stream lane 和 Redis replay；
- `make demo-scale` 已验证 2 个 agent-worker replica 均 healthy。

上述限制已在 Phase 1/2 收敛（2026-12-02）：

1. provider 有 per-endpoint 并发上限、429/5xx circuit breaker 和 `Retry-After` 冷却；
2. `agent-events` 默认 64 分区，topic 增长只增不减；
3. PostgreSQL 有 retention/归档、usage buffer、runtime cache 和 pool 指标；
4. Agent Worker 已接 GatewayRouter；
5. run event Lua 使用 hash tag，Redis Cluster 兼容；
6. 后台维护任务通过 PG advisory lock 每 pass 选一个副本；
7. per-agent / per-user 配额仍是硬上限，provider 限额仍是外部硬约束。

本文件记录当前已完成内容、后续决策和分阶段实施计划。

---

## 1. 当前已完成

### 1.1 队列与 claim

- [x] `QueuedRuns` 改为按 `created_at, id` FIFO，而不是全局 `topic_seq`；
- [x] 增加 partial index `idx_agent_runs_queued_due`（Phase 3 已由 `idx_agent_runs_queued_class_due` 取代）；
- [x] 迁移后 `ANALYZE agent_runs`，避免新索引无统计信息导致 seq scan；
- [x] `ClaimRunsWithQuota` 批量 claim：
  - `FOR UPDATE SKIP LOCKED`
  - user / agent / session advisory lock 一次查询批量获取
  - 每个 scope 只 count 一次 running
  - 一条 `UPDATE ... RETURNING *` 写入多个 run
  - 每条 run 独立 attempt token
- [x] `EnqueueRunsWithQuota` 批量 enqueue：
  - 一次事件的多 agent 目标共享事务
  - session 批量 upsert
  - 全局队列上限改为软限制
  - daily runs 聚合 upsert
- [x] worker replay loop 按 idle worker 数 claim，避免重复入队；
- [x] sweeper 使用 PG session advisory lock 单 leader；
- [x] quota cache（5s TTL，admin update/reset 失效）；
- [x] `agent-events` publisher key 改为 `event_id`，热 topic 不再固定一个 partition。

### 1.2 Streaming

- [x] `CMD_AGENT_RUN_EVENT` 替换为 `CMD_AGENT_RUN_EVENT_BATCH`；
- [x] `PushRunEventsToUser` 批量 RPC；
- [x] Gateway 连接增加 `streamCh` lane（256 帧 / 1 MiB，control > stream > data）；
- [x] `RunEventBatcher` per-user 10ms 聚合，最多 64 条 / 256 KiB；
- [x] terminal / durable / heartbeat 立即 flush；
- [x] heartbeat 不写 Redis replay、不占 seq；
- [x] Redis event log 使用单条 Lua（INCR + RPUSH + LTRIM + EXPIRE）；
- [x] 群内 Agent stream 默认只发给 actor，最终答案走 IM 消息 fan-out；
- [x] `pkg/sdk`、`web/app` 支持 batch 解码。

### 1.3 回复路径

- [x] `httpclient.SendAccepted`：发送一次，不等待 `msg_id`；
- [x] `Harness.finalize` 不再被 receipt lookup 阻塞；
- [x] `ReplyReconciler` 异步补齐 `reply_msg_id`；
- [x] `reply_client_msg_id` 作为稳定关联键；
- [x] Web `runStreamStore` 用 `clientMessageId` 匹配 completed run，避免占位消息和最终消息重复。

### 1.4 Bot SDK

- [x] `pkg/botsdk.Stream` 支持 `FlushInterval`、`BatchSize`、`MaxPendingBytes`、`MaxRetries`；
- [x] 定时 flush、`WriteBatch`、背压、retry-safe seq；
- [x] `Finalize` 前强制 flush；
- [x] 并发/重试/背压/timer 退出测试。

### 1.5 压测与文档

- [x] `cmd/agent-bench`：enqueue / claim / poll / batch claim；
- [x] `scripts/agent-perf.sh`；
- [x] `docs/agent-concurrency-2026-12.md` 记录基线和改造后结果；
- [x] `make test` 全量通过；
- [x] `make demo` + Playwright 验证 Agent 创建、发布、流式回复、最终消息；
- [x] `make demo-scale` 验证 2 个 agent-worker replica。

---

## 2. 关键决策

### 2.1 只支持 OpenAI-compatible 协议

后续只支持 OpenAI-compatible API：

```text
POST /v1/chat/completions
GET  /v1/models
```

包括但不限于：

- OpenAI
- DeepSeek
- Azure OpenAI（OpenAI-compatible endpoint）
- OpenRouter
- vLLM
- Ollama（OpenAI-compatible 模式）
- LiteLLM / Higress / 其他 OpenAI-compatible gateway（可选）

不再引入 provider-specific SDK。

### 2.2 移除 Bifrost

状态：已完成。下面保留决策记录。

决定：

- 删除 Bifrost 作为 LLM gateway / 控制面；
- 不再依赖 Bifrost virtual key、monthly budget、rate limit、customer；
- `internal/llm` 保留为 provider catalog / resolver，不保留 Bifrost 形状的 `VirtualKeySpec` / `CustomerSpec`；
- Nonoka 自己负责简单 budget / rate limit；
- 如果以后需要多 provider 路由/治理，再接可选的 OpenAI-compatible gateway（LiteLLM、Higress 等），但不作为当前必选项。

### 2.3 不引入 LiteLLM 作为当前必选依赖

LiteLLM 的 Python SDK 是库，只能运行在 Python 进程内；Go 服务要用它必须运行 LiteLLM Proxy 服务。当前预算/限流需求简单，暂不引入额外 Python 服务。

如果未来需要：

- 多 provider 路由 / fallback；
- virtual key / team budget / spend tracking；
- admin UI；
- 集中 429/重试；

再评估 LiteLLM Proxy、Higress 或其他 OpenAI-compatible gateway。

### 2.4 Nonoka 负责简单治理

保留并扩展：

- per-user / per-agent 并发；
- daily runs / tokens / cost；
- monthly tokens / cost（新增）；
- per-session queued 上限；
- 可选 Redis token bucket（per-agent RPM/TPM）；
- provider 429 退避。

不追求完整 billing / invoice / team 层级；保持简单、可解释、可压测。

---

## 3. 目标架构

```text
                         ┌─────────────────────────────┐
                         │ OpenAI-compatible provider  │
                         │ (DeepSeek/OpenAI/OpenRouter)│
                         └─────────────┬───────────────┘
                                       │ HTTPS / SSE
                                       │
Kafka agent-events ──► agent-worker x N (stateless, consumer group)
  (64+ partitions)         │
                           ├── PostgreSQL primary + PgBouncer
                           ├── Redis (Cluster/Sentinel, hash-tagged run events)
                           ├── OpenFGA x N
                           ├── MCP / external tools (bounded concurrency)
                           └── GatewayRouter ──► gateway x M (session index)
                                                   │
                                                   └── WebSocket clients
```

可选：

```text
agent-worker → OpenAI-compatible gateway (LiteLLM/Higress) → providers
```

该 gateway 必须是无状态/可共享治理状态；如果不满足，就不引入。

---

## 4. P0：让“多 worker 集群”真正成立

### P0-1 Agent Worker 接 GatewayRouter

状态：已完成。`cmd/agent-worker` 启动 `realtime.NewGatewayRouter` 并 `SetRouter`，只向用户所在 Gateway push。

现状：

- `cmd/msgworker/main.go` 已创建 `GatewayRouter`，并调用 `rawPusher.SetRouter(router)`；
- `cmd/agent-worker/main.go` 目前只调用 `realtime.NewGatewayPusher(gatewayAddrs, logger)`，没有 `SetRouter`。

后果：

- 有 N 个 Gateway 时，每个 Agent stream batch 都会向所有 Gateway 发 gRPC；
- 只有持有用户连接的 Gateway 真正需要；
- Gateway 越多，Agent Worker 的 push 放大越严重。

实施：

- 在 `cmd/agent-worker` 创建 `realtime.NewGatewayRouter(redisClient, nodeTTL, logger)`；
- `pusher.SetRouter(router)`；
- 启动 router 的 Redis pub/sub；
- 检查 `cmd/bot-worker` 是否需要同样处理；
- 检查 `cmd/nonoka-im/wire.go` 的 `provideRunEventBroadcaster` 是否需要 router；
- 测试 4 / 8 Gateway 下的 Agent stream gRPC QPS 和无效 push。

验收：

- 多 Gateway 下 Agent stream 只发送到 session 所在节点；
- 关闭一个 Gateway 时，router 失效并回退/重试符合预期；
- `nonoka_gateway_stream_dropped_total` 保持可控。

### P0-2 Redis Cluster 兼容性

状态：已完成。key 改为 `agent:run:{<runID>}:seq` / `agent:run:{<runID>}:events`，单测覆盖 hash tag 与 replay。

当前：

```text
agent:run:<runID>:seq
agent:run:<runID>:events
```

Lua 同时操作两个 key；Redis Cluster 要求同 slot。当前没有 hash tag，Cluster 下会失败。

实施：

改成：

```text
agent:run:{<runID>}:seq
agent:run:{<runID>}:events
```

或合并成单 key / stream。

测试：

- Redis Cluster 集成测试；
- Cluster 下 `Append` / `Since` / replay；
- failover 时 Lua 行为；
- 单 Redis/Sentinel 回归。

验收：

- Redis Cluster 下 Agent stream 可正常写入和重放；
- 不再出现 `CROSSSLOT`。

### P0-3 Kafka partition 数与 worker 副本数

状态：已完成。`agent-events` 默认 64 分区，`EnsureTopicAtLeast` 只增不减，agent-worker 支持 fake runtime 副本压测。

Kafka consumer group 的并行度上限是 partition 数：

- 12 分区 → 最多 12 个 consumer 分配 partition；
- 超出 partition 数的 agent-worker 副本基本拿不到 partition；
- 每个 consumer 内部还有 keyed dispatcher 的 worker pool，但前提是拿到 partition。

实施：

- `agent-events` 提升到 64 或 128 分区；
- `agent-worker` consumer `worker_count` 与单副本并行度匹配；
- `bot-worker` 使用独立 group，不受另一 group 影响；
- 文档明确：agent-worker group member 数上限 ≈ partition 数；
- 做 4 / 8 / 16 副本压测。

验收：

- 副本增加时 Kafka lag 和 queue drain 近线性改善；
- 没有大量 idle consumer；
- broker CPU / 网络 / rebalance 稳定。

### P0-4 PostgreSQL 历史数据治理

状态：已完成基础能力。`DeleteExpiredTerminalRuns` / `DeleteUsageEventsBefore` / `ReconcileUsageDaily` + maintenance leader + 可选 NDJSON.gz 归档；分区仍按 `docs/operations/retention.md` 的阈值后置。

现状：

- `agent_runs` 没有全局 retention；
- `agent_run_steps`、`agent_usage_events`、`agent_tool_invocations`、`agent_run_citations` 持续增长；
- queued partial index 只覆盖 queued，但表变大后 VACUUM / 索引 / 备份都会变慢。

建议分两步：

#### 第一步：retention + 归档

- `agent_runs` 终态按 `finished_at` / `created_at` 保留 90～180 天；
- 子表按 `run_id` 关联保留；
- 批量删除或归档到冷存储；
- 监控表大小、index bloat、autovacuum lag；
- 保证 claim / replay / sweep 查询能走索引。

#### 第二步：分区（数据量达到阈值再做）

阈值建议：

- `agent_runs` > 20–50M 行或 > 50–100GB；
- 子表 > 100M 行；
- retention delete 明显影响 autovacuum。

建议：

- `agent_runs` 按月 `RANGE(created_at)` 分区；
- `agent_run_steps`、`agent_usage_events`、`agent_run_citations`、`agent_tool_invocations` 同步按月或按 run_id hash 分区；
- 注意 PostgreSQL 分区表的唯一约束必须包含分区键；
- `agent_runs.id` 查询如果只带 id，会扫描所有分区；需要评估是否保留全局索引/路由键；
- 确保 `QueuedRuns` / `ClaimRunsWithQuota` / `SweepStaleRuns` 的 SQL 能 partition pruning。

验收：

- retention 任务可重复执行、可观测；
- 删除/归档不阻塞在线 claim；
- 分区后关键查询计划不回退。

### P0-5 HTTP Transport 连接池

状态：已完成 `internal/httpx`，并用于 model provider、agent IM reply、MCP 与 OpenFGA。

当前问题：

- Agent model client 使用 `http.DefaultTransport`；
- IM reply client 使用默认 Transport；
- `MaxIdleConnsPerHost` 默认是 2；
- 高并发下连接频繁重建、TIME_WAIT、TLS 握手放大。

建议统一 tuned transport：

```go
&http.Transport{
    Proxy:                 http.ProxyFromEnvironment,
    MaxIdleConns:          512,
    MaxIdleConnsPerHost:   128,
    MaxConnsPerHost:       0, // 或按 provider 限额设置
    IdleConnTimeout:       90 * time.Second,
    TLSHandshakeTimeout:   10 * time.Second,
    ExpectContinueTimeout: 1 * time.Second,
}
```

分别用于：

- model provider / optional OpenAI-compatible gateway；
- IM HTTP reply；
- MCP HTTP；
- OpenFGA HTTP。

要求：

- 配置化，不要每个副本硬编码；
- 压测连接复用率、TIME_WAIT、p99；
- 对 provider 设置合理的 `MaxConnsPerHost`，避免超过 provider 并发限制。

### P0-6 PgBouncer + 每副本 DB pool 核算

状态：已完成工具与指标。`make db-budget` 核算连接预算；gateway/agent-worker 暴露 `sql.DBStats` pool 指标；PgBouncer profile 保留 transaction pooling + prepared statements。

现状：

- `configs/agent-worker.yaml` 默认 `max_open_conns=30`、`max_idle_conns=5`；
- N 个副本的 pool 总和必须低于 PostgreSQL `max_connections`；
- 其他服务（gateway/msgworker/bot-worker）也占连接。

实施：

- 使用 PgBouncer transaction pooling；
- 确认 GORM/pgx 与 PgBouncer 的 prepared statement 兼容；
- 计算：

```text
sum(service replicas × max_open_conns) + admin reserve < PG max_connections
```

或全部走 PgBouncer，按 PgBouncer 的 pool 配置核算；

- 压测 claim / enqueue / usage 写入下的连接等待。

验收：

- 8 / 16 副本下没有 `too many connections`；
- DB pool 等待和 PgBouncer queue 可观测；
- 不会因为连接池把 claim 延迟放大。

---

## 5. P1：单副本吞吐与稳定性

### P1-1 OpenAI-compatible provider 容量 / 429 策略

状态：已完成。provider guard 支持 per-endpoint 并发上限、最终 429/5xx circuit breaker、`Retry-After` 冷却；Eino 内建重试保持关闭。

替换原 Bifrost 容量项。

需要确认：

- provider RPM / TPM；
- provider 并发连接上限；
- 429 `Retry-After`；
- 5xx / 超时重试策略；
- 是否需要多 provider fallback；
- 是否需要可选 OpenAI-compatible gateway。

如果直连 provider：

- `RunGuard` 检查 daily/monthly tokens/cost；
- Eino 内建 model retry；
- 429 按 `Retry-After` 退避；
- 记录 provider 429、latency、tokens。

如果接可选 gateway：

- 必须确认其 budget/rate-limit 状态在副本间一致；
- 否则只把它当无状态路由，治理仍在 Nonoka。

### P1-2 每副本重复的后台任务

状态：已完成。MCP health、reply reconcile、audit/agent retention、usage reconcile 通过 `internal/agent/maintenance` 的 per-pass PG advisory lock 选一个副本；本地 MCP janitor 和 group invalidation subscriber 仍每副本运行。

当前每副本可能运行：

- `mcpAdmin.HealthCheckLoop`；
- `replyReconciler.Run`；
- `auditRelay.Run`（`ClaimAuditOutbox` 基本安全）；
- audit retention purge；
- group member invalidation subscriber（Redis pub/sub，每副本订阅合理）。

Bifrost 移除后：

- `ensureAgentGatewayKeys` 删除；
- model key cleanup 删除。

建议：

- sweeper 已是 leader；
- MCP health、reply reconcile、retention purge 做 leader 或 shard；
- 或收敛到独立 `agent-maintenance` 单副本 job；
- audit relay 保留多副本，但监控 claim 竞争；
- 所有维护任务加 metrics：leader、duration、last_success。

### P1-3 usage / quota 行锁

状态：已完成。ledger 同步写，daily aggregate 由 `UsageBuffer` 1s/512 key 批量 upsert；预算检查包含 pending；每日 ledger 对账。

当前每个 model turn 仍写：

- `agent_usage_events`；
- `agent_usage_daily` 的 user / agent 行；
- `agent_runs` token 汇总。

同一 Agent 并发 run 更新同一条 `agent_usage_daily` 行。

建议：

- usage buffer 按 `(day, scope, key)` 聚合；
- 每 1s 或 run 结束 flush；
- `agent_usage_events` 保留幂等 ledger；
- `RunGuard.BeforeModel` 使用本地 + 缓存 usage；
- 控制最大 overshoot（flush interval × intake）；
- 增加 metrics：buffer size、flush duration、dropped。

### P1-4 Agent runtime config cache

状态：已完成。`internal/agent/runtimecache` 缓存 agent/version/model/MCP；管理端写操作通过 Redis pub/sub 失效。

每个 run 仍查询：

- `GetAgent`；
- `GetVersion`；
- `ResolveForRun`；
- 每个 MCP binding 的 `GetServerByID` / `GetTool`。

建议：

- `AgentRuntimeCache` key `(agent_id, version)`；
- TTL 10–30s；
- publish / disable / delete 通过 Redis pub/sub 或 version bump 失效；
- MCP server/tool 定义单独短 TTL；
- 模型 endpoint 可复用 provider config cache。

### P1-5 OpenFGA 多副本 + 短 TTL authz cache

状态：已完成。cache 可配置 TTL/容量，Redis pub/sub 跨副本失效，Prometheus collector 暴露命中/驱逐/条目数。

- OpenFGA 多副本共享 DB；
- 对 `CanAccessTopic` / `CanUseAgent` 做短 TTL cache；
- 权限撤销必须主动失效或使用很短 TTL；
- 不要缓存敏感资源内容，只缓存决策；
- 压测 OpenFGA p99、连接数、缓存命中率。

### P1-6 MCP 连接和外部工具并发

状态：已完成。Provider 增加 global/per-server semaphore、per-server circuit breaker 和 inflight/error/circuit metrics；写工具继续走 approval。

每个 agent-worker 副本：

- `MCPProvider MaxClients=64`；
- N 副本 = N × 64 个潜在外部连接；
- 外部 MCP 可能自身限流。

建议：

- 全局 / per-server / per-user semaphore；
- MCP health leader；
- circuit breaker；
- 超时和降级；
- 写工具继续走 approval；
- 记录 MCP p99、inflight、error rate。

---

## 6. P2：调度隔离与公平性（已收敛）

Phase 3 不追求完整多租户/多集群。当前项目没有 tenant 实体，引入 tenant 层级、加权 DRR、cell router 会把复杂度扩散到 IM、Gateway、Kafka 和部署层，收益不足。

### 6.1 交互式 vs 批量 worker pool

- `agent_runs.run_class = interactive | batch`；
- 当前 IM 触发默认 `interactive`；
- `batch` 由未来的内部 workflow/submitter 显式写入，本阶段不新增公开异步 prompt API；
- 两个 class 共用 `agent-events`、数据库和 executor/harness；
- `run_workers` 与 `batch_run_workers` 独立，batch 池不占用 interactive worker；
- `AGENT_MAX_CONCURRENT_RUNS` 仍是 per-agent 总硬上限。

### 6.2 hot agent 公平队列

- 新增 `agent_queue_heads` 每 `(agent_id, run_class)` 一条虚拟队列；
- 按 `last_claimed_at NULLS FIRST` 轮转 active agent；
- 每轮每 agent 取有限候选，按 rank 交错，hot backlog 不能填满候选窗口；
- claim 后递减 head 计数并推进 LRU；即使因 per-agent cap 未 claim 到也推进，避免饱和 agent 挡路；
- 维护任务周期修复 head 计数；
- 旧 FIFO 保留为 `disable_fair_scheduler: true` 的回滚路径；
- 设计细节见 `docs/design/agent-scheduling.md`。

### 6.3 Cell-based 多集群：暂缓

当前明确不做：

- 不引入 cell router、cell-local ID、跨 cell session/run 路由；
- 不引入 tenant 级加权公平队列；
- 不新增 per-tenant quota 表；
- 不把 Agent 调度器改造成通用多租户任务平台。

未来只有在出现以下条件时才单独做 RFC：

1. 单 PostgreSQL / Kafka / Redis 已成为真实容量或故障隔离瓶颈；
2. 有明确的数据驻留/租户隔离要求；
3. 能接受每 cell 独立数据面、全局只保留路由/配置控制面；
4. 有真实用户到 cell 的映射和迁移/回滚方案。

### 6.4 异步工作流

当前 `agent_runs + sweeper + lease` 可支撑短到中等时长任务。小时级/多步骤 durable workflow 暂不替换为 Temporal/Hatchet；如果未来需要，再单独评估。

## 7. 实施计划

### Phase 0：OpenAI-compatible direct provider（优先）

分支：`refactor/llm-openai-direct`

任务：

- [x] `internal/llm` 增加 direct provider 模式；
- [x] `model_catalog` 增加 provider / base_url / model_key / key_ref / pricing / context；
- [x] `ResolveForRun` 返回 provider endpoint；
- [x] 删除 `bifrostTransport`；
- [x] 删除 Bifrost Admin API 调用；
- [x] 删除 `agent_gateway_keys` / `platform_gateway_keys` / `gateway_key_cleanup`；
- [x] 删除 `BIFROST_*` 配置和 compose `bifrost` 服务；
- [x] 简单 monthly budget + optional Redis rate limit；
- [x] fake OpenAI-compatible server 测试；
- [x] `make demo` + Playwright 验收。

实现补充（2026-12-01）：

- `model_catalog` 额外增加 `max_tokens_field` 与 `reasoning_effort`。直连 DeepSeek 实测 `max_completion_tokens` 被接受但被忽略，必须默认 `max_tokens`。
- `providerTransport` 负责 429/5xx/网络重试、`Retry-After`、typed error；Eino 内建重试关闭，避免嵌套重试放大。
- 月度预算按 user/agent 聚合 `agent_usage_daily`，不新增月度表；Redis 限流默认 fail-open。
- `agent-worker` 已接 GatewayRouter；run event Redis key 已加 hash tag；model/IM/MCP/OpenFGA HTTP client 使用 tuned transport。

验收记录（2026-12-01）：

- `make test`、`make test-release-gate`、`make compose-config` 通过。
- DeepSeek 实连 `NONOKA_LLM_LIVE=1 go test ./test/agentlive -run TestDeepSeekDirect` 通过。
- `make demo` 实测：注册/登录 → `/admin` Models（seed `deepseek-flash`、key ready、probe、新建 `deepseek-v4-pro`）→ 新建/发布 Agent → 聊天流式回复 → run 记录 `model_key=deepseek-flash`、tokens/cost、user/agent usage 均正确。
- `agent-bench -mode=usage` 实测 hot-agent 行锁竞争明显：c8 下 distinct 约 895/s（p50 3.8ms），hot-agent 约 325/s（p50 10.7ms，p99 120ms），为后续 usage buffer 提供依据。

验收：

- 不启动 Bifrost，Agent 正常对话；
- 流式、tool call、usage、429 错误正常；
- 全量测试通过。

### Phase 1：P0 多 worker 集群

可与 Phase 0 并行的小项：

- [x] `feat/agent-gateway-router`：Agent Worker 接 GatewayRouter；
- [x] `fix/realtime-redis-cluster`：run event hash tag + Cluster 测试；
- [x] `perf/http-transport-pools`：统一 HTTP Transport。

随后：

- [x] `perf/kafka-partitions`：64/128 分区 + 副本压测入口；
- [x] `perf/agent-retention`：retention/归档；分区评估；
- [x] `chore/pgbouncer-sizing`：PgBouncer + pool 核算。

### Phase 2：P1 稳定性

- [x] `perf/agent-usage-buffer`；
- [x] `perf/agent-runtime-cache`；
- [x] `chore/agent-maintenance-leader`；
- [x] `perf/openfga-authz-cache`；
- [x] `perf/mcp-concurrency`；
- [x] provider 429 / 容量策略。

### Phase 1/2 实现补充（2026-12-02）

- Kafka：`agent-events` 默认 64 分区；`EnsureTopicAtLeast` 只增不减；`kafka-init` 支持 IM 12 / agent 64 的 per-topic 配置。`make agent-replica-bench REPLICAS=4` 会用 `AGENT_FAKE_RUNTIME=1` 启动 scale stack，并打印 topic/consumer-group 视图，便于 4/8/16 副本验证。
- Usage：`agent_usage_events` 继续同步写 ledger，`agent_usage_daily` 改为 1s/512 key 聚合 flush；预算检查包含本副本 pending delta；maintenance 每天用 ledger 对账昨日聚合。
- Runtime cache：agent/version/model/MCP 短 TTL 缓存 + Redis pub/sub 失效；管理端 publish/status/delete、MCP registry、model catalog 写入会广播失效。
- Maintenance：MCP health、reply reconcile、audit retention、agent retention、usage reconcile 改为每次 pass 抢 PG advisory lock；sweeper 继续独立 leader。
- OpenFGA：cache 配置化、容量上限、Redis 跨副本失效、Prometheus collector。
- MCP：全局/每 server 并发 semaphore + per-server circuit breaker + metrics。
- Provider：每 provider+baseURL+model 并发上限、最终 429/5xx circuit breaker、`Retry-After` 冷却；Eino 重试仍关闭。
- Retention：终态 run 默认 180 天、usage ledger 365 天；支持 dry-run、NDJSON.gz 归档、usage 对账；分区阈值和 DDL 见 `docs/operations/retention.md`。
- PgBouncer：`make db-budget` 核算连接预算；gateway/agent-worker 暴露 `sql.DBStats` pool 指标。
- Bot SDK：`pkg/botsdk` 默认 tuned transport、可配置 retry/backoff、Stream stats、Webhook `MaxInFlight`；`pkg/sdk` 修复 heartbeat（seq 0）被 RunStream 去重丢弃的问题。
- Bench：hot-agent c32 usage 从约 360/s、p99 502ms 提升到约 737/s、p99 264ms（本机 PostgreSQL，包含一次 flush，非生产 SLA）。
- 验收：`make demo` + Playwright 完成注册、Agent 创建/发布、真实 DeepSeek 回复；DB 中 run 与 user/agent daily usage 一致。`make agent-replica-bench REPLICAS=2` 验证 64 分区 + 2 个 healthy agent-worker 副本及 consumer group 分配。

### Phase 3：调度隔离与公平性（已收敛）

- [x] `run_class = interactive | batch` + 独立 worker pool；
- [x] hot agent 公平队列（`agent_queue_heads` + per-agent round-robin）；
- [x] worker 完成后 wake/refill，去掉 500ms 空转；
- [x] class 级队列 / active / utilization / queue wait / starvation 指标；
- [x] `cmd/agent-load` 端到端 load generator + 2/4/8/16 replica 矩阵脚本；
- [x] `pkg/sdk` / API run class 字段；
- [x] cell-based 多集群从 Phase 3 移出，仅保留暂缓说明；
- [x] 不引入 tenant 模型、加权 DRR、公开 batch prompt API、admin queue API。

实现说明：

- interactive 与 batch 共享 `agent-events` 和 executor，只拆 worker pool / claim class；
- fair queue 只认 `agent_id`，不认 tenant；未来如有多租户，映射到 agent 组即可；
- `disable_fair_scheduler: true` 保留旧 FIFO 回滚路径；
- `batch_run_workers: 0` 可关闭 batch pool。
- `pkg/sdk.AgentRun` 暴露 `runClass`；`pkg/botsdk` 的 External Bot Protocol / Webhook / Stream 语义不变，本轮只做回归验证，避免为了调度器改动外部 bot 协议。

本地压测记录（2026-12-02，32 users @ 1 msg/s/user，64 partitions，fake runtime 150ms）：

| replicas | completed/s | send p50 | e2e p50 | 说明                                      |
| -------: | ----------: | -------: | ------: | ----------------------------------------- |
|        2 |        24.7 |    679ms |   24.4s | 全部 run 最终完成                         |
|        4 |        27.2 |    611ms |   29.2s | 全部 run 最终完成                         |
|        8 |        26.5 |    646ms |   29.3s | 19 个 terminal event 未在 cooldown 内收到 |

原始报告目录 `test/loadtest/reports/agent-matrix-20261202-190945/` 因 2/4/8 组合未 drain、指标口径不对，已在发布清理中删除；干净矩阵见 [2026-12-agent-replica-matrix.md](../benchmarks/reports/2026-12-agent-replica-matrix.md)。原始 run 为本地证据，不随仓库提交。

这轮矩阵暴露的是 **IM 消息/outbox/agent-events 上游链路** 的延迟，不是 agent worker claim：DB 中 run 的 queue wait p50 只有约 0.1–0.9s，但 run 创建时间被拉长到远超发送窗口。继续加 agent-worker replica 不会解决该瓶颈；后续若要提升端到端吞吐，应先优化 msgworker/outbox/agent-events 链路，再做 16 replica + 128 partition 的容量认证。16 replica 未在本机运行（内存不足），不把本机数字当作生产结论。

---

## 8. 容量模型

```text
总并发 run ≈ min(
  agent-worker 副本数 × run_workers,
  Kafka agent-events 分区数 × 单分区处理能力,
  provider 并发 / RPM / TPM,
  per-agent / per-user 配额总和,
  PostgreSQL claim / 写入能力
)
```

注意：

- per-agent 配额是硬上限；单 Agent 不会因为 worker 副本增加而超过 `AGENT_MAX_CONCURRENT_RUNS`；
- Kafka group member 数上限 ≈ partition 数；
- N 个副本的 DB pool 总和必须低于 PG / PgBouncer 容量；
- provider 429 是外部硬约束，worker 扩容不能消除。

---

## 9. 压测矩阵

| 场景                                          | 目的                                |
| --------------------------------------------- | ----------------------------------- |
| 1 / 2 / 4 / 8 agent-worker 副本，fake runtime | claim 分布、queue drain、无重复 run |
| 64 / 128 Kafka partitions                     | 副本扩展上限                        |
| 1000 sessions，单 hot agent                   | per-agent 锁与配额上限              |
| 10k sessions，多 agents                       | 接近线性扩展                        |
| 4 / 8 gateway                                 | GatewayRouter 后 push 放大是否消失  |
| Redis Cluster                                 | Lua / hash tag / replay             |
| provider fake 429 / 5xx                       | 退避与重试                          |
| 真实 DeepSeek 10–20 runs                      | provider smoke，不烧大量 token      |

---

## 10. 指标与告警

必须能观测：

### Queue / claim

- `nonoka_agent_queue_queued{class}`
- `nonoka_agent_queue_oldest_age_seconds{class}`
- `nonoka_agent_worker_claim_batch_size{class}`
- `nonoka_agent_worker_claim_batch_duration_seconds{class}`
- `nonoka_agent_worker_runs_total{class,result}`
- `nonoka_agent_worker_run_duration_seconds{class}`
- `nonoka_agent_worker_active_runs{class}`
- `nonoka_agent_worker_worker_utilization{class}`
- `nonoka_agent_worker_workers{class}`
- `nonoka_agent_worker_queue_wait_seconds{class}`
- `nonoka_agent_worker_starvation_total{class}`
- `nonoka_agent_worker_agent_running{agent_id}`
- `nonoka_agent_schedule_heads{class}`

### Kafka

- consumer lag
- fetched / processed / DLQ
- rebalance 次数
- partition 分布

### Provider

- request count / 429 / 5xx
- latency p50/p95/p99
- input/output tokens
- provider concurrency
- `Retry-After`

### Streaming

- stream events total
- batch size
- `nonoka_gateway_stream_dropped_total`
- replay append / read latency
- Redis Cluster errors

### DB / Redis / MCP

- `nonoka_db_pool_in_use_connections` / `nonoka_db_pool_wait_count_total`
- claim lock waits
- autovacuum lag / table size
- Redis memory / evictions
- `nonoka_agent_usage_buffer_pending`
- `nonoka_agent_runtime_cache_hits_total` / `entries`
- `nonoka_agent_provider_inflight` / `provider_circuit_open`
- `nonoka_agent_mcp_inflight_calls` / `mcp_circuit_open`
- `nonoka_agent_maintenance_leader` / `last_success_timestamp`
- `nonoka_openfga_cache_hits_total` / `entries`

---

## 11. 风险与回滚

### 移除 Bifrost

风险：

- 预算/限流语义变化；
- per-agent key 删除影响现有 agent；
- model catalog bootstrap 变化。

缓解：

- 用 `LLM_PROVIDER_MODE=direct|openai_compatible_proxy` 做开关；
- 先 shadow 记录 usage，再切 hard limit；
- migration 保留旧表一段时间，再 drop；
- 真实 DeepSeek smoke + fake provider 测试。

### PG 分区

风险：

- 唯一约束 / 查询计划回退；
- 迁移锁表；
- retention 误删。

缓解：

- 先 retention，后分区；
- 在 staging 用生产规模数据演练；
- 分区表按 `created_at`，保留最近 90–180 天；
- 备份 + dry-run。

### Redis Cluster

风险：

- Lua CROSSSLOT；
- failover 时 seq 回退；
- replay 缺失。

缓解：

- hash tag；
- Cluster 集成测试；
- 保留 MemoryRunEventStore 测试路径；
- 客户端重连/重试。

### Kafka 扩分区

风险：

- rebalance；
- key 分布变化；
- 消费者短暂停顿。

缓解：

- 低峰扩；
- 监控 lag；
- 分区数 >= 目标副本数；
- 保留回滚配置。

---

## 12. 文件地图

### Agent / queue

- `internal/agent/worker/worker.go`
- `internal/agent/worker/dispatcher.go`
- `internal/agent/worker/ports.go`
- `internal/agent/executor/executor.go`
- `internal/agent/sweeper/sweeper.go`
- `internal/agent/app/quota.go`
- `internal/agent/app/usage_buffer.go`
- `internal/agent/app/retention.go`
- `internal/agent/app/reply_reconciler.go`
- `internal/agent/app/harness.go`
- `internal/agent/runtimecache/`
- `internal/agent/maintenance/`
- `internal/agent/fakeruntime/`
- `internal/data/agent/agent.go`
- `internal/data/agent/queue_heads.go`
- `internal/data/agent/quota.go`
- `internal/data/agent/retention.go`
- `internal/data/agent/lock.go`
- `internal/data/agent/reply_reconcile.go`
- `internal/data/migrations/026_agent_queue_concurrency.sql`
- `internal/data/migrations/027_agent_reply_reconcile.sql`
- `internal/data/migrations/028_agent_runs_analyze.sql`
- `internal/data/migrations/030_agent_retention.sql`
- `internal/data/migrations/031_agent_run_class_fair_queue.sql`

### Streaming / gateway

- `internal/realtime/publisher.go`
- `internal/realtime/batcher.go`
- `internal/realtime/eventlog.go`
- `internal/realtime/pusher.go`
- `internal/gateway/connection.go`
- `internal/gateway/push.go`
- `internal/gateway/manager.go`
- `api/im/v1/packet.proto`
- `api/im/v1/push.proto`
- `pkg/sdk/realtime_packets.go`
- `web/app/lib/realtime.ts`
- `web/app/stores/runStreamStore.ts`

### LLM / provider

- `internal/llm/`
- `internal/agent/eino/model.go`
- `internal/agent/eino/bifrost_transport.go`（待删除）
- `internal/agent/eino/bifrost_adapter_test.go`（待删除/替换）
- `internal/agent/executor/ports.go`
- `cmd/agent-worker/main.go`
- `cmd/nonoka-im/wire.go`
- `configs/agent-worker.yaml`
- `deploy/compose/demo.yml`
- `deploy/compose/scale.yml`

### SDK / bot

- `pkg/sdk/`
- `pkg/botsdk/`
- `internal/bot/`

### Benchmark / docs

- `cmd/agent-bench/`
- `cmd/agent-load/`
- `scripts/agent-perf.sh`
- `scripts/agent-replica-matrix.sh`
- `scripts/agent-replica-bench.sh`
- `scripts/db-budget.sh`
- `docs/agent-concurrency-2026-12.md`
- `docs/operations/retention.md`
- `docs/design/agent-scheduling.md`
- `docs/benchmarks/agent-loadtest.md`
- `docs/operations/pgbouncer-sizing.md`
- `AGENT_REFACTOR.md`

---

## 13. 实施顺序建议

如果只能串行：

1. **Phase 0：移除 Bifrost，direct OpenAI-compatible provider**；
2. P0-1 GatewayRouter；
3. P0-2 Redis hash tag；
4. P0-5 HTTP Transport；
5. P0-3 Kafka partitions；
6. P0-4 retention（分区后置）；
7. P0-6 PgBouncer；
8. P1 usage buffer / runtime cache；
9. P1 background leader / OpenFGA / MCP；
10. P2。

如果可以并行：

- 主会话做 Phase 0；
- 子分支并行做 `GatewayRouter`、`Redis hash tag`、`HTTP Transport`；
- 之后合并 Kafka / retention / PgBouncer。

---

## 14. 已确认默认值（2026-12-02）

- [x] provider：继续以 OpenAI-compatible 协议为准，可配置多个 endpoint；
- [x] 月度 budget：per-user + per-agent；
- [x] retention：runs 180 天、usage ledger 365 天、turns 默认不单独删除；
- [x] Redis token bucket：保留可选，默认关闭，provider 429/circuit 为兜底；
- [x] 可选 OpenAI-compatible gateway：保留为部署选项，不作为代码依赖；
- [x] 目标副本数：8，压测覆盖 4/8/16；
- [x] 目标 Kafka 分区数：agent-events 64，128 作为压测选项。

---

## 15. 一句话

Agent Worker 已能安全多副本；GatewayRouter、Redis Cluster hash tag、Kafka 64 分区、HTTP 连接池、PG retention、usage buffer、runtime cache、maintenance leader、OpenFGA cache、provider/MCP capacity guard 和 PgBouncer 预算均已落地。单个热门 Agent 的并发仍由 per-agent 配额和 provider 限额决定，不能靠无限加 worker 解决。
