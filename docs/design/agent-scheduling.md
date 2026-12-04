# Agent 调度隔离与公平性

> Status: implemented (2026-12)。Scope: `internal/agent/worker`、`internal/data/agent`、`cmd/agent-worker`。

## 1. 问题

旧的 `agent_runs` 只有一个全局 FIFO 候选窗口。一个 hot agent 可以把窗口全部占满：

- 其他 agent 的 run 即使更早，也进不了 `QueuedRuns(limit)`；
- per-agent 并发上限只能限制 hot agent 同时跑多少，不能阻止它占满候选扫描；
- 增加 worker 副本无效，因为每个副本都会看到同一批 hot 候选。

本阶段只解决 Agent 子域的 noisy-neighbor 问题，不引入 tenant 实体、cell 路由或跨集群拓扑。

## 2. Run class

`agent_runs.run_class`：

- `interactive`：IM 用户等待回复的 run，默认；
- `batch`：后台任务、长任务、未来 workflow。

两个 class 共享 Kafka `agent-events`、数据库和执行代码，但使用独立 worker pool：

```yaml
agent_worker:
  run_workers: 8
  batch_run_workers: 2 # 0 关闭 batch pool
```

batch pool 不占用 interactive worker。`AGENT_MAX_CONCURRENT_RUNS` 仍是 per-agent 总硬上限。

## 3. 公平队列

新增 `agent_queue_heads`：

```sql
agent_queue_heads(
  agent_id bigint,
  run_class varchar(16),
  queued_count integer,
  last_claimed_at timestamptz,
  updated_at timestamptz,
  primary key (agent_id, run_class)
)
```

调度过程：

1. 按 `last_claimed_at ASC NULLS FIRST` 选最多 `fair_heads_per_poll` 个 agent；
2. 每个 agent 取最多 `fair_runs_per_agent` 条 due 且不被 session order 阻塞的 run；
3. 按每 agent 的 rank 交错：所有 agent 的第 1 条优先，然后第 2 条；
4. 交给现有 `ClaimRunsWithQuota` 做并发 claim；
5. claim 后更新 head 计数和 `last_claimed_at`；
6. 即使因 per-agent cap 没 claim 到，也推进 head，避免饱和 agent 挡住其他 agent；
7. 维护任务周期性从 `agent_runs` 修复 head 计数。

不使用 `PARTITION BY` 直接扫全部 queued 行：窗口函数会随 backlog 线性变慢，而且不能和 `FOR UPDATE` 同时使用。这里的窗口只覆盖 `heads × per_agent` 个候选。

## 4. 配置

```yaml
agent_worker:
  disable_fair_scheduler: false
  fair_heads_per_poll: 64
  fair_runs_per_agent: 4
  fair_starvation_threshold: 60s
```

`disable_fair_scheduler: true` 只用于回滚/诊断，会退回旧 FIFO。

## 5. 指标

- `nonoka_agent_queue_depth_by_class{class}` / `nonoka_agent_queue_oldest_age_seconds_by_class{class}`
- `nonoka_agent_worker_active_runs{class}`
- `nonoka_agent_worker_worker_utilization{class}`
- `nonoka_agent_worker_claim_batch_size{class}`
- `nonoka_agent_queue_wait_seconds{class}`
- `nonoka_agent_worker_starvation_total{class}`
- `nonoka_agent_worker_agent_running{agent_id}`
- `nonoka_agent_schedule_heads{class}`

## 6. 非目标

- 不引入 `tenant_id`、tenant 级 quota 或加权 DRR；
- 不新增公开的任意 prompt 异步提交 API；
- 不做 cell-based 多集群。cell 是独立 RFC，当前部署保持单 cell；
- 不改变 External Bot Protocol 和 Gateway/IM 消息链路。
