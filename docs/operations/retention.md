# 数据保留、归档与备份

Retention 让消息和 Agent 表保持有界，同时不影响在线 IM。IM 历史、Agent run/usage、Audit 是三个独立的保留窗口。

## 1. 默认值

| 数据 | 默认 | 说明 |
| --- | --- | --- |
| IM `messages` / `inboxes` / `mention_inboxes` | 不自动删除 | 需要显式运行 `make im-retention` |
| Agent terminal runs（`completed` / `failed` / `cancelled`） | 180 天 | cutoff 用 `COALESCE(finished_at, created_at)` |
| `agent_turns` | 与 runs 相同，opt-in | 默认 `IncludeTurns=false`；turns 是长会话上下文，删除会丢历史 |
| `agent_usage_events` | 365 天 | 按 `created_at` 独立清理；月度配额/成本审计需要更长窗口 |
| Audit `audit_events` | 365 天 | append-only；由 agent-worker 的 audit retention 任务清理 |
| Agent retention batch size | 500 | 限制在 `[1, 5000]`；每 pass 一个有界 batch，循环到返回 0 |

Agent 常量在 `internal/agent/domain/retention.go`：`DefaultRunRetentionDays`、`DefaultUsageRetentionDays`、`DefaultRetentionBatchSize`、`MaxRetentionBatchSize`。maintenance job 负责生效配置和 cutoff offset。

## 2. IM 历史保留

IM retention 默认关闭，需要显式运行：

```bash
RETENTION_DAYS=180 RETENTION_DRY_RUN=1 make im-retention
RETENTION_DAYS=180 make im-retention
```

`cmd/im-retention`：

- 分批删除旧 `messages`、`inboxes`、`mention_inboxes`；
- 保留 `topic_seqs` 和 conversation summary；
- 启用 Meilisearch 时，为删除入队 durable index-delete task，由 relay 处理；
- 首次非 dry-run 会创建 `created_at` retention 索引；
- 用 `RETENTION_ARGS` 限制批次，例如 `-batch 5000 -max-batches 1000`；
- dry-run 不写数据（索引不存在时可能扫描更久）；
- 不删除 `im_files` 附件行；附件字节存在 `im_files` MongoDB collection 中，没有 object storage bucket/lifecycle policy。

删除 MongoDB 行不会同步缩小 Meilisearch 索引；命令会入队 durable delete task，relay 异步处理。

## 3. Agent run / usage 保留

安全顺序（每个已关闭的日期）：

1. 从 `agent_usage_events` reconcile `agent_usage_daily`（`ReconcileUsageDaily`），只重算 `input_tokens`、`output_tokens`、`cost_usd`；`runs` 是 admission bookkeeping，不修改。
2. 然后再清理早于 usage cutoff 的事件。

在事件已删除后再 reconcile 某一天是破坏性的：recompute 会把当天的 token/cost 重置为 0。永远不要 reconcile 已经超出 usage retention 窗口的日期。

Run retention 与 usage events 独立。删除 run 不会删除 `agent_usage_events`；`run_id` 不是外键，允许变成 dangling。

### 删除语义

`internal/data/agent.Store.DeleteExpiredTerminalRuns`：

- 选择早于 cutoff 的 terminal run：`ORDER BY COALESCE(finished_at, created_at), id LIMIT ? FOR UPDATE SKIP LOCKED`；
- 在同一事务里删除 `agent_run_citations`、`agent_run_steps`、`agent_tool_invocations`、`agent_approvals`、`agent_checkpoints`，可选 `agent_turns`；
- 最终 `DELETE` 重新检查 terminal 状态和 cutoff；
- 永不删除 queued、running、`waiting_approval`；
- 幂等，多 worker 可安全并发（各自锁不同 batch）。

`DeleteUsageEventsBefore` 使用同样的 bounded / SKIP LOCKED 模式。

删除 run/turn 不会删除 `agent_sessions`、`agent_context_snapshots` 或 IM 消息。Session compaction/cleanup 是独立问题。

### Dry run 与 stats

`DryRun: true` 只统计候选 run 和子行，不删除/归档。`DeleteUsageEventsBefore` 有同样的 `dryRun` 参数。`RetentionStats` 返回 `pg_total_relation_size`、`pg_class.reltuples` 估算和每个表的 oldest retained timestamp；`agent_runs` 的 age 只覆盖 terminal 行。

### Archive

Archive 可选。archive hook 为 nil 时删除是永久的。`app.FileArchiver` 每 batch 写一个 `*.ndjson.gz`，每行：

```json
{"kind":"run|step|citation|tool_invocation|approval|checkpoint|turn","run_id":123,"data":{...}}
```

- archive 在 delete transaction 内、任何 `DELETE` 之前写；
- archiver 返回错误会回滚，不丢行；
- checkpoint 只归档 metadata（`state_bytes`、`checkpoint_id`、timestamps），不复制 Eino 的 opaque `state` bytea；
- 文件 fsync + 原子 rename；
- archive 成功但 commit 失败可能留下重复文件，读取方按 `run_id` 去重。

Migration `030_agent_retention.sql` 在 goose transaction 内建普通索引。超大 live table 要在低写入窗口执行，或先 offline 建 concurrent index，再让 `CREATE INDEX IF NOT EXISTS` 变成 no-op。

建议：专用 volume、`0700` 权限、off-host copy/retention policy；run rows/turns 含 prompt 和会话片段。

### 分区评估

现在不要分区。满足以下任一条件并持续一段时间再评估：

- `agent_runs` 超过约 50M 行或 100 GB，或 retention 每天删除 >1M 行；
- terminal-run delete batch 超过 5s，autovacuum 跟不上 dead tuple，或 retention 索引不再 fit memory；
- `agent_usage_events` 超过约 100M 行，或月度配额查询开始扫描超过一个月。

需要时优先 monthly range partitioning：

- `agent_usage_events` 直接按 `created_at` 分区。
- `agent_runs` 当前 cutoff 表达式不能做 partition key。加 stored generated column，再按它分区：

```sql
ALTER TABLE agent_runs
    ADD COLUMN retention_at timestamptz
    GENERATED ALWAYS AS (COALESCE(finished_at, created_at)) STORED;

-- New parent table (offline migration); keep the old table as a child while
-- backfilling, then attach/detach partitions.
CREATE TABLE agent_runs_partitioned (LIKE agent_runs INCLUDING ALL)
    PARTITION BY RANGE (retention_at);

CREATE TABLE agent_runs_2026_01 PARTITION OF agent_runs_partitioned
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
```

子表（`agent_run_steps`、`agent_tool_invocations`、`agent_approvals`、`agent_checkpoints`、`agent_turns`）没有外键，所以分区 retention 要么继续按 `run_id` 删除，要么按 run-ID range 分区。不要在迁移时加 FK，否则 detach 旧分区会变贵。

## 4. Audit 保留

- `audit_events` 是 append-only；默认保留 365 天，由 agent-worker 的 `audit retention` 任务清理。
- 审计记录 actor/action/resource/before-after（白名单脱敏）/request-id/trace-id/ip；不记录 prompt、正文、密钥。
- 审计同步写失败时进入 `audit_outbox`；业务动作不因审计失败回滚，但 outbox relay 会重试。
- 审计保留期和合规要求由部署方最终决定；修改默认值要同步更新 `AUDIT_RETENTION_DAYS`。

## 5. 备份

- PostgreSQL 是 users、conversations、Agent runs/approvals/usage/audit、bot deliveries 的权威存储；用 PITR 备份。
- MongoDB 是 messages、inboxes、mentions、topic sequence floors、IM files 的权威存储；用 replica-set consistent snapshot 或 `mongodump`。
- Redis 不是消息正文的 durable store；丢 Redis 需要客户端重新认证，但不会丢已持久化消息。
- 升级 msgworker 时注意 topic seq allocator：旧版本从 `im:seq:<topic>` 分配，新版本从 `topic_seqs` 分配。先停所有旧 msgworker，再启动新版本；启动 backfill 会把 `topic_seqs.max_seq` 抬到持久化消息的最高 seq。
- 恢复演练要覆盖：PostgreSQL PITR、MongoDB snapshot、OpenFGA store/model、provider key/secret、Kafka topic 配置。

## 6. 相关命令

```bash
make im-retention
RETENTION_DAYS=180 RETENTION_DRY_RUN=1 make im-retention
make search-reindex
make demo-down
```

Agent retention 由 `agent-worker` 的 maintenance runner 执行；配置见 `AGENT_RUN_RETENTION_DAYS`、`AGENT_USAGE_RETENTION_DAYS`、`AGENT_RETENTION_BATCH`、`AGENT_RETENTION_DRY_RUN`。
