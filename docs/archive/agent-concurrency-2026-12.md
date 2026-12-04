# Agent queue and claim concurrency (2026-12)

> Status: archived (2026-12)。这是一份历史实验记录，不代表当前代码。当前 Agent 调度见 [../design/agent-scheduling.md](../design/agent-scheduling.md)，索引见 [README.md](README.md)。

This note records the Agent run-queue design constraints, the local probe baseline, and the `cmd/agent-bench` / `scripts/agent-perf.sh` tooling used to compare changes. It is a lab document, not a production SLA.

Status: Phase 1/2 queue work (bounded scan, batch claim/enqueue, sweeper leader, quota cache), reply receipt decoupling, stream batching and usage aggregate buffering are implemented. Runtime config caching, maintenance leadership, provider/MCP capacity guards and retention are covered by `AGENT_REFACTOR.md` and their focused tests.

The measured path is only the PostgreSQL admission/queue work:

```text
Kafka agent-events
  -> Dispatcher: topic auth + trigger-message read + ActiveAgentsByBot
  -> EnqueueRunWithQuota -> agent_runs (status=queued)
  -> replay loop (default 1s): QueuedRuns(ctx, 64)
  -> bounded work channel -> AGENT_RUN_WORKERS
  -> QuotaService.ClaimRun -> ClaimRunWithQuota
       (row lock + per-user/per-agent advisory locks + live usage reads)
  -> Execute: lease, heartbeat, model/tool work
  -> finalize: IM reply + turn/snapshot + terminal run state
```

Every step before the model call is a database operation that runs per run. At high concurrency the queue scan, claim transaction and reply send become the throughput limit before the model provider does.

### End-to-end latency split and matrix isolation

The DB bench above starts at `agent_runs` admission. The end-to-end replica matrix (`cmd/agent-load`) starts at the client send, so it also includes IM persistence and the outbox relay. To attribute that gap, the server exposes four cumulative histograms:

| Stage | Series | Process |
| --- | --- | --- |
| IM message timestamp -> run row | `nonoka_agent_worker_dispatch_event_age_seconds{class}` | agent-worker dispatcher |
| Outbox row created -> Kafka publish | `nonoka_agent_outbox_publish_age_seconds` | msgworker outbox relay |
| Run created -> claimed | `nonoka_agent_queue_wait_seconds{class}` | agent-worker executor |
| Claimed -> terminal | `nonoka_agent_worker_run_duration_seconds{class}` | agent-worker executor |

The first two are observed only on a successfully created run / published row and skip missing or future timestamps. They are cumulative per process: use `after - before` over one measured window, never the post-window sample alone.

> **The earlier 2/4/8 replica matrix (2026-12-02) is contaminated and should not be used.** `scripts/agent-replica-matrix.sh` did not drain `agent_runs` or wait for `agent-events` lag to reach zero between combinations, and it captured only a post-window `/metrics` scrape (cumulative per process). Runs left over from one combination were still executing while the next was measured, so those rows mixed admission latency with the previous row's backlog. The corrected procedure gates lag and queued/running depth before and after each generator run, records queue snapshots (including the backlog at generator exit), and reports only before/after metric deltas. A clean 2/4/8 rerun is **pending**; this document records no replacement replica numbers yet.

The design sections describe the shape the benchmark is meant to validate; check the branch's migrations and worker wiring for which pieces are already merged. The baseline numbers include a queue-scan rewrite that was measured separately, so they are not evidence that the rewrite is present on a given base commit. The test database can also carry migrations from parallel work; use a quiesced or dedicated database for comparable numbers.

## 1. Queue scan: FIFO ordering with a partial index

Before this change the query filtered `status='queued'`, applied `next_attempt_at`, enforced per-session order with a correlated `NOT EXISTS`, and ordered globally by `topic_seq, id`:

```sql
SELECT r.*
FROM agent_runs r
WHERE r.status = 'queued'
  AND (r.next_attempt_at IS NULL OR r.next_attempt_at <= now())
  AND NOT EXISTS (
    SELECT 1 FROM agent_runs p
    WHERE p.session_id = r.session_id
      AND p.id <> r.id
      AND (p.topic_seq < r.topic_seq
           OR (p.topic_seq = r.topic_seq AND p.id < r.id))
      AND p.status IN ('queued', 'running', 'waiting_approval')
  )
ORDER BY r.topic_seq, r.id
LIMIT $1;
```

`idx_agent_runs_session_order (session_id, topic_seq, id, status)` helps the anti-join inside one session, but it does not provide a global queue order. With a deep queue the planner must find eligible rows and sort before the limit; the probe measured ~476 ms for `QueuedRuns(64)` with 100k queued rows.

The implemented query orders by admission time and gives the planner an index that matches the scan (migration `026_agent_queue_concurrency.sql`):

```sql
SELECT r.*
FROM agent_runs r
WHERE r.status = 'queued'
  AND (r.next_attempt_at IS NULL OR r.next_attempt_at <= now())
  AND NOT EXISTS (/* same per-session predecessor check */)
ORDER BY r.created_at, r.id
LIMIT $1;

CREATE INDEX IF NOT EXISTS idx_agent_runs_queued_due
    ON agent_runs (created_at, id)
    WHERE status = 'queued';

-- Optional companion for QueueStats/min(created_at); the scan itself uses the
-- (created_at, id) index above.
CREATE INDEX IF NOT EXISTS idx_agent_runs_queued_created
    ON agent_runs (created_at)
    WHERE status = 'queued';
```

Why this shape:

- `created_at, id` is FIFO by admission, with `id` as a stable tie-breaker. The per-session `NOT EXISTS` still guarantees that only the earliest run of a session is runnable; global FIFO does not break session order.
- The partial predicate keeps the index small and lets the scan stop after `LIMIT` for the common case (no delayed retries, no blocked head).
- `QueueStats` (count + oldest queued) benefits from the same partial index; it no longer scans the full status index just to produce operator gauges.
- `next_attempt_at` is still a residual filter. If delayed retries become a large fraction of the queue, add a second partial index for `next_attempt_at IS NOT NULL` or split due/immediate scans. Do not drop the residual condition just to make the index look simpler.
- If many candidates are blocked by an earlier run in the same session, even a perfect FIFO index may walk past them. That case needs the batch claim below plus `FOR UPDATE SKIP LOCKED`, not a larger limit.

Probe result on the local test stack: 100k queued, `QueuedRuns(64)` changed from **476 ms** to **0.43 ms** with the `created_at` rewrite and partial index. That is a local relative result. Re-run `agent-bench -mode poll` on the same host before drawing a before/after conclusion. `EXPLAIN (ANALYZE, BUFFERS)` on the implemented query uses `idx_agent_runs_queued_due` and a nested-loop anti-join instead of a parallel hash anti-join.

## 2. Batch claim

Today the replay loop polls up to 64 IDs and hands them to the worker pool. Each worker then performs one claim transaction per ID. A full work queue can receive the same ID on a later poll while an earlier copy is still waiting, so losers do a row read/lock attempt just to discover `status != queued`.

Implemented primitive (`Store.ClaimRunsWithQuota`):

1. Claim a bounded batch in one transaction. The implementation locks the candidate rows with `FOR UPDATE SKIP LOCKED`, takes user/agent/session advisory locks in sorted order, reads running counts and daily usage once per unique key, then updates each eligible row with its own attempt token. The CTE below is the SQL shape the transaction approximates; the actual code keeps the budget/session checks in Go so it can return a denial list:

```sql
WITH candidates AS (
    SELECT id
    FROM agent_runs
    WHERE status = 'queued'
      AND (next_attempt_at IS NULL OR next_attempt_at <= now())
      AND NOT EXISTS (/* per-session predecessor */)
    ORDER BY created_at, id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE agent_runs r
SET status = 'running',
    attempts = attempts + 1,
    attempt_id = gen_random_uuid()::text,
    started_at = now(),
    lease_until = now() + ($2 * interval '1 millisecond')
FROM candidates c
WHERE r.id = c.id
RETURNING r.*;
```

(The attempt token is generated per row. If the SQL function is not available, pass an array of tokens or generate them in the application and join by ordinality; never reuse one token for a whole batch.)

2. Return one row per run with its own `attempt_id` fencing token. Batch claim must not weaken the fencing contract: every later write still presents the attempt token.
3. Keep the batch small (8–64) and refill as workers free up. A batch is not a lease reservation; rows not handed to a worker can be released or left for the lease/sweeper path, but holding a lease while waiting for a slot wastes concurrency.
4. Use `SKIP LOCKED` so concurrent workers/processes do not queue behind the same row. The existing optimistic claim remains correct; the batch version only reduces round trips and duplicate attempts.
5. Quota admission and batch claiming must be designed together. A batch prefilter can select candidates, but a hard per-user/per-agent budget still needs a serialized decision. Options are a short per-candidate quota phase after the batch, or a reservation scheme with bounded overshoot. Do not bypass the budget check to make the batch fast.

The bench's claim mode currently calls `ClaimRun` per ID, or `ClaimRunWithQuota` with `-quota`, and verifies that every seeded run reaches `running` exactly once. Once a batch primitive exists, add a `claim-batch` scenario and compare claims/s, p99 and duplicate attempts against this baseline.

## 3. Batch enqueue

A single dispatch currently does, per agent:

- session upsert + select;
- advisory locks for user, agent and (with quota) session;
- two live usage reads;
- one run insert;
- two daily-usage upserts.

For an event that mentions several agents this repeats the same work. The target batch path:

- resolve active agents in one query (already the case for `ActiveAgentsByBot`);
- bulk upsert sessions with `INSERT ... ON CONFLICT ... RETURNING`;
- insert all runs with one `INSERT ... SELECT unnest(...)` / `ON CONFLICT (event_id, agent_id) DO NOTHING`;
- increment daily usage once per `(day, scope, key)` with grouped upserts;
- preserve idempotency on `(event_id, agent_id)` and the per-session queue cap.

The benchmark's enqueue mode measures the plain `Store.EnqueueRun` path (session upsert + one insert), with users/agents/sessions created outside the measured window. It does not include the production quota locks and usage upserts. Treat the enqueue number as a floor and add a quota-path scenario if the dispatcher change needs to be compared directly.

## 4. Sweeper leader

Every `agent-worker` currently starts its own sweeper loop. With N replicas, all replicas scan the same stale leases, then race to requeue or fail the same rows. Most of that work is repeated and some of it creates avoidable lock waits.

Implemented: one sweeper leader per deployment, elected with a PostgreSQL session advisory lock (`Store.TrySweepLock`):

```sql
SELECT pg_try_advisory_lock(hashtextextended('nonoka:agent:sweeper', 0));
```

- The leader holds the lock on a dedicated connection. If the connection dies, PostgreSQL releases the lock and another replica can take over.
- Followers skip scanning but keep their normal run pool and consumer work.
- The leader still uses attempt-id fencing and `maxAttempts`; leadership does not grant permission to replay a run with a committed side effect.
- Expose a `sweeper_leader` gauge and log leadership changes so a stuck connection is visible.
- Sweep in bounded batches and keep the sweeper independent from the model pool; a stuck model call must not delay stale-run recovery.

This is not measured by `agent-bench` (it has no worker process). Validate it with two agent-worker replicas, one stale run, and logs/metrics showing one sweeper acting and the other skipping.

## 5. Quota and usage buffering

`ClaimRunWithQuota` serializes admission with transaction-scoped advisory locks on the user and agent, then reads live daily usage. This is correct but makes a hot agent a serialization point even when the limits are unlimited or far from being reached. The local probe saw hot-agent claims at ~129/s (c8) versus ~292/s for distinct agents (c8), with advisory-lock waits above one second at c32. The wait is the cost of correctness, not just query latency.

Implemented: the quota cache (5s TTL, invalidated on admin updates) and usage aggregate buffering (`app.UsageBuffer`, `Store.RecordUsageLedger` + `Store.AddUsageDeltas`). The durable `agent_usage_events` row is still written synchronously; only the hot `agent_usage_daily` upsert is coalesced. Budget checks read DB usage plus the process-local pending delta, and a daily maintenance pass reconciles closed days from the ledger.

Target shape for usage buffering:

- cache effective quota rows in the worker for a short TTL (a few seconds); invalidate on admin writes or accept the bounded staleness for non-critical limits;
- buffer usage deltas per `(day, scope, key)` and flush every 1 second or N events with one multi-row upsert; keep `agent_usage_events` as the idempotent ledger so a retry cannot double-count;
- keep hard budget admission based on last-flushed usage plus in-process pending deltas; document the maximum overshoot as `flush_interval × intake` and keep a safety margin;
- do not buffer live concurrency counts. A concurrency limit must count `running` rows (or use a reservation with a TTL); a stale buffered count can oversubscribe the model provider;
- skip the advisory locks entirely when both limits are unlimited, and take them in a fixed order when a budget decision is required to avoid deadlocks.

The hot-agent `-quota` bench scenario isolates this serialization. After buffering, compare hot-agent claims/s and p99 against the same scenario; the target is for hot-agent throughput to approach the distinct-agent curve rather than the lock-bound line.

Local post-change probe (200 runs, 2 steps, flush included, same host):

| Scenario            |            Before |      After buffer |
| ------------------- | ----------------: | ----------------: |
| usage hot-agent c32 | ~360/s, p99 502ms | ~737/s, p99 264ms |
| usage hot-agent c8  |  ~537/s, p99 87ms | ~506/s, p99 140ms |

The c8 number is within run-to-run noise on this host; the c32 result shows the expected removal of the hot-row serialization. `agent-bench -mode=usage -buffer` reproduces it.

## 6. Streaming batching

Every `port.StreamEvent` becomes a `realtime.RunEvent` and a Gateway `CMD_AGENT_RUN_EVENT_BATCH`. Publishing one Redis ring entry and one WebSocket frame per model token makes frame/Redis cost scale with token count rather than answer count.

The batcher shape:

- `realtime.RunEventBatcher` aggregates per user for a short window (10 ms), with a hard cap of 64 events / 256 KiB per frame; terminal and durable events flush immediately;
- heartbeat events are not written to the replay ring and do not consume a sequence number;
- non-delta events stay ordered and durable in `agent_run_steps`; Redis keeps the last 500 events per run for 15 minutes through one Lua script (`INCR` + `RPUSH` + `LTRIM` + `EXPIRE`) so replay from `GET /v1/agent-runs/{id}/events?afterSeq=` is unchanged;
- the Gateway keeps streams on a separate bounded lane (256 frames / 1 MiB) with priority below control and above the persistent notify lane. A slow stream consumer can drop stream frames without blocking persistent message delivery;
- sequence numbers must stay monotonic across a batch. A reconnect replays from the last seen `afterSeq`, including the in-flight batch boundary.

This reduces Gateway frames and Redis operations, but it is not visible in `agent-bench` (database-only). Measure it with the Gateway/loadtest metrics and the stream event counters, not with the queue benchmark.

## 7. Reply receipt decoupling

`Harness.finalize` used to call `Sender.SendWithReceipt` synchronously with a 10 s timeout before committing the turn, snapshot and terminal run state. A slow IM/Gateway path therefore held a model worker slot after the model had finished. This branch makes the send non-blocking and reconciles the durable `reply_msg_id` asynchronously.

Implemented shape:

- commit the run as completed with the stable `reply_client_msg_id` and `reply_msg_id = 0`; `ReplyReconciler` scans the partial index below and fills the durable ID later:

```sql
CREATE INDEX IF NOT EXISTS idx_agent_runs_pending_reply
    ON agent_runs (id)
    WHERE status = 'completed'
      AND reply_msg_id = 0
      AND reply_client_msg_id <> '';
```

- `ReplyReconciler` scans that index, resolves by `client_msg_id`, and stores the returned `reply_msg_id` idempotently; the IM's `client_msg_id` dedupe makes the send safe. The reconciler can run on every replica because the update is conditional on `reply_msg_id = 0`;
- commit the turn and snapshot with the run completion. A terminal run event can be emitted when the run is durable; a separate reply-receipt event is emitted when the relay observes the send ACK;
- keep `reply_client_msg_id` and `GetRunByReplyClientMsgID` so clients and the SDK can recover a lost receipt;
- expose pending reply age/count. A stuck relay must not silently keep runs in `running` or leave completed runs with `reply_msg_id = 0` forever.

This separates model throughput from IM send latency. It is orthogonal to the database queue benchmark, but it changes worker slot occupancy, which is why it belongs in the same high-concurrency design note.

## Local baseline probe

All numbers below are from the local test stack, not production:

- PostgreSQL 15 container from `docker-compose.test.yml` on `127.0.0.1:5433` (`nonoka_im_test`);
- one host, synthetic sessions/runs, no model calls, no Kafka/Redis load;
- a warm-ish database but not a tuned benchmark cluster;
- single-run observations, useful for relative before/after comparisons only.

Do not compare these numbers across hosts, container CPU limits, PostgreSQL settings or after unrelated schema changes. Re-run the same matrix on the same host before and after a change.

| Probe                                                       | Shape               |   Local result |
| ----------------------------------------------------------- | ------------------- | -------------: |
| Enqueue, distinct agents                                    | 200 runs, c8        | ~85 enqueues/s |
| Enqueue, distinct agents                                    | 200 runs, c32       | ~91 enqueues/s |
| Claim, distinct agents                                      | 200 runs, c8        |  ~292 claims/s |
| Claim, distinct agents                                      | 200 runs, c32       |  ~194 claims/s |
| Claim, one hot agent (quota path)                           | 200 runs, c8        |  ~129 claims/s |
| Claim, one hot agent (quota path)                           | 200 runs, c32       |  ~126 claims/s |
| Hot-agent advisory lock waits                               | c8/c32              | observed > 1 s |
| `QueuedRuns(64)`, 100k queued, original query               | single poll latency |        ~476 ms |
| `QueuedRuns(64)`, 100k queued, `created_at` + partial index | single poll latency |       ~0.43 ms |

### Post-change local matrix (200 runs)

The same host/test stack after the batch claim/enqueue implementation. These numbers are from `scripts/agent-perf.sh` with `RUNS=200`, `POLL_RUNS=10000`, `POLL_POLLS=10`; latency is per operation (per batch for `-batch`). They are relative measurements, not a production SLA.

| Scenario                            |   c | Throughput/s | p99 ms |
| ----------------------------------- | --: | -----------: | -----: |
| enqueue distinct (plain path floor) |   8 |          631 |     97 |
| enqueue distinct (plain path floor) |  32 |          504 |    318 |
| claim distinct (per-ID)             |   8 |          961 |     75 |
| claim distinct (batch, 16)          |   8 |          833 |    208 |
| claim distinct (batch, 16)          |  32 |          761 |    263 |
| claim hot agent (per-ID, no quota)  |   8 |          846 |     73 |
| claim hot agent (per-ID, quota)     |   8 |          143 |    197 |
| claim hot agent (per-ID, quota)     |  32 |           65 |    925 |
| claim hot agent (batch, 16, quota)  |  32 |          229 |    875 |
| poll `QueuedRuns(64)`, 10k queued   |   1 |         86.0 |     24 |
| poll `QueuedRuns(64)`, 100k queued  |   1 |         68.7 |     25 |

The batch hot-agent path is slower than the per-ID path **without** quota because the batch path always performs the user/agent/session admission decision; compare it to `claim-hot-quota`, not to plain `ClaimRun`. Against the production quota path it is materially faster at c32.

The poll numbers are the end-to-end GORM call, not the SQL execution time (which is sub-millisecond in `EXPLAIN`). The first post-change run picked a stale plan until `ANALYZE agent_runs` ran; migrations 026/028 and the bench seed now analyze the table. The 100k run seeds 100k rows in ~24s and then measures only the poll calls (p50 ~9.7ms, p99 ~25ms on the local stack).

Interpretation:

- Distinct agents scale with connection-level parallelism until row/update contention and connection overhead dominate; c32 being slower than c8 is a signal to check lock waits and connection pool sizing, not to add workers.
- The hot-agent numbers were taken through the quota admission path. The per-agent advisory lock serializes claims even when all runs use different sessions. Plain `ClaimRun` does not take those locks and will look closer to the distinct-agent curve.
- Enqueue is dominated by per-run session upsert/select and insert, not by the target batch insert yet.
- The poll rewrite is the largest single improvement in the table. Verify it with `EXPLAIN (ANALYZE, BUFFERS)` and the same 100k queue depth; a queue with many blocked sessions will not show the same 0.43 ms.

## Running the benchmark

Prerequisites: Go 1.25, Docker (unless `SKIP_DEPS=1`), and the test PostgreSQL from `docker-compose.test.yml`.

Full matrix (starts/stops test dependencies, writes reports):

```bash
make agent-bench
# or
./scripts/agent-perf.sh
```

The script writes one compact JSON report per scenario and a `summary.jsonl` under:

```text
test/loadtest/reports/agent-perf-<timestamp>/
```

The report directory is gitignored. Run the benchmark against a quiesced test database: seeding a deep queue and the base queue scan can hold table locks for seconds to minutes, and integration tests that `TRUNCATE` the agent tables will wait behind it. Use `POLL_RUNS` to trade depth for runtime:

```bash
POLL_RUNS=10000 ./scripts/agent-perf.sh   # quick smoke
POLL_RUNS=100000 ./scripts/agent-perf.sh  # reproduce the baseline depth
```

Useful environment overrides:

```bash
RUNS=500 ./scripts/agent-perf.sh                 # enqueue/claim rows
POLL_RUNS=100000 POLL_POLLS=20 ./scripts/agent-perf.sh
SKIP_DEPS=1 KEEP_DEPS=1 ./scripts/agent-perf.sh  # use an existing test DB
AGENT_BENCH_DSN='host=... dbname=... port=...' ./scripts/agent-perf.sh
```

Individual scenarios against an already-running test stack:

```bash
# enqueue: distinct users/agents/sessions
go run ./cmd/agent-bench -mode enqueue -runs 200 -concurrency 8 \
  -cleanup -json

# claim: bulk seed, then claim each run exactly once
go run ./cmd/agent-bench -mode claim -runs 200 -concurrency 8 \
  -cleanup -json

# hot agent through the production quota/advisory-lock path
go run ./cmd/agent-bench -mode claim -runs 200 -concurrency 32 \
  -hot-agent -quota -cleanup -json

# queue scan regression: 100k queued, 64-row polls
go run ./cmd/agent-bench -mode poll -runs 100000 -polls 20 \
  -concurrency 1 -cleanup -json
```

Flags:

| Flag           | Meaning                                                 |
| -------------- | ------------------------------------------------------- |
| `-dsn`         | PostgreSQL DSN; defaults to the test stack on port 5433 |
| `-mode`        | `enqueue`, `claim` or `poll`                            |
| `-runs`        | rows to enqueue/seed; poll mode queue depth             |
| `-concurrency` | concurrent DB operators                                 |
| `-polls`       | poll mode: total `QueuedRuns(64)` calls                 |
| `-hot-agent`   | one agent for every run instead of one agent per run    |
| `-quota`       | claim mode: use `ClaimRunWithQuota` (advisory locks)    |
| `-batch`       | claim mode: use the batch claim transaction             |
| `-batch-size`  | rows per batch claim (default 16)                       |
| `-cleanup`     | delete rows with this process's prefixes before exit    |
| `-json`        | emit one compact JSON object on stdout                  |

`-cleanup` deletes only rows whose `event_id`/`topic`/`name`/`username` carries the process's unique prefix. It never drops tables and never deletes by an id range. If a process is killed with `SIGKILL`, its rows are left behind; rerun with `-cleanup` on a fresh run does not remove the old prefix. Inspect `agent_runs` by the `agent-bench:` prefix if a crash cleanup is needed.

## What to compare

Before/after a queue or index change, keep the host, DSN, `RUNS`, `CONCURRENCY`, `POLL_RUNS` and `POLL_POLLS` identical, then compare:

1. `throughput_per_sec` and `latency_ms.p50/p95/p99` for every scenario.
2. Claim correctness fields: `claimed == runs`, `not_claimed == 0`, `rows_running == claimed`, `duplicate_claims == 0`, `errors == 0`.
3. Poll latency at the same queue depth; run `EXPLAIN (ANALYZE, BUFFERS)` on the exact `QueuedRuns` SQL to confirm the planner uses the FIFO partial index and does not sort the whole queue.
4. Enqueue throughput and p99. A batch-enqueue change should improve the mention-fanout case (one event, several agents) more than the single-agent loop; measure both.
5. End-to-end stages for a replica comparison: `send_latency_ms` from the generator, then the delta of `nonoka_agent_worker_dispatch_event_age_seconds`, `nonoka_agent_outbox_publish_age_seconds`, `nonoka_agent_queue_wait_seconds` and `nonoka_agent_worker_run_duration_seconds`. Run the matrix only with the pre/post lag and queue-drain gates enabled; a row measured over a backlog is not comparable.
6. Lock behavior while a hot-agent run is active:

```sql
SELECT wait_event_type, wait_event, count(*)
FROM pg_stat_activity
WHERE datname = 'nonoka_im_test'
GROUP BY 1, 2
ORDER BY 3 DESC;

SELECT locktype, mode, granted, count(*)
FROM pg_locks
GROUP BY 1, 2, 3
ORDER BY 4 DESC;
```

Record the commit, PostgreSQL image and any index migration next to the reports. The bench is intentionally database-only; streaming batching, reply receipt decoupling and sweeper leadership need separate worker/gateway measurements.

## Bench coverage

| Item | Bench coverage |
| --- | --- |
| Queue scan order, FIFO partial index | `poll` (before/after latency at a fixed depth) |
| Batch claim | `claim -batch -batch-size=16` (batch path) and `claim` per-ID baseline |
| Batch enqueue | `enqueue` (plain path floor); multi-agent quota path still needs a dedicated scenario |
| Sweeper leader | not covered by the DB bench (run two agent-worker replicas and compare sweeper metrics/logs) |
| Quota cache / usage buffering | `claim -quota -hot-agent` isolates advisory-lock serialization; `usage -hot-agent -buffer` measures buffered daily aggregates |
| Streaming batching | not covered by the DB bench (Gateway `stream` lane and event counters) |
| Reply receipt decoupling | not covered (reply relay age/count and an IM send-latency fault test) |
| E2E replica matrix / latency split | `cmd/agent-load` + `scripts/agent-replica-matrix.sh`; corrected queue-drain and before/after metric gates. Clean 2/4/8 rerun **pending** |

The tooling is deliberately additive: it does not change the agent worker, store methods, migrations or production behavior. Record the commit and the index set alongside every report so a later run is comparable.

## Fair scheduler baseline (2026-12 Phase 3)

`agent-bench -mode fair` compares the old FIFO candidate window with the new per-agent round-robin scheduler. One example on the local test PostgreSQL (500 hot runs, 20 other agents, one run each):

```text
fair:       candidates=26 agents=23 hot_runs=4
classic:    candidates=64 agents=3  hot_runs=62
```

The old path is dominated by the hot agent; the fair path includes every active agent in the first scheduling round and caps the hot agent's candidate share. This is a scheduler-shape check, not a production throughput SLA. The end-to-end replica matrix is produced by `cmd/agent-load`; see `docs/benchmarks/agent-loadtest.md`.
