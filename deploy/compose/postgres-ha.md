# PostgreSQL topology for 1k–3k msg/s and 10k online

Status: technical assessment for `feat/perf-scale` (2026-11-28). Scope is the self-hosted deployment described by `deploy/compose/`; it does not change application code. Numbers marked "lab" come from this repository's own load tests, not from a production benchmark.

Target assumed here: 10k concurrent WebSocket connections, 1k–3k accepted messages/s, 2–4 gateways, 3–6 msgworkers, the default 100ms conversation coalescing interval, and message bodies in MongoDB. If most messages trigger an agent, or if ingress is HTTP with `Idempotency-Key` on every message, the PostgreSQL write budget changes and must be measured separately.

## Verdict

**A PostgreSQL scaling cluster is not necessary for 1k–3k msg/s and 10k concurrent online users.** One primary is enough for the write load because:

- message bodies, inboxes and delivery/read status live in MongoDB; PostgreSQL only materializes the per-user conversation summary and its read watermark;
- the only per-message PostgreSQL write on the WebSocket path is the conversation-summary upsert, and it is now asynchronous and coalesced per topic;
- the lab already sustained ~950 msg/s of P2P traffic on one gateway and one msgworker; before coalescing, a 100-member group at 100 msg/s generated ~10k conversation row updates/s and the run still completed, with the cost showing up as msgworker CPU/wall time rather than a database outage.

**A production deployment does need a hot standby with automated failover and PITR backups.** That is an availability requirement, not a throughput requirement. In other words:

- "cluster" as in Citus / sharding / multi-primary: **not needed** at this target;
- "cluster" as in primary + standby + failover: **recommended for production**, because a single primary is a single point of failure.

The first scaling levers, in order, are: fix large-group conversation fan-out, put PgBouncer in front, route reporting reads to the standby when measurements justify it, partition append-heavy tables, and only then consider sharding.

---

## 1. Where PostgreSQL is and is not on the IM hot path

### System-of-record split

| Data | Store | Role |
| --- | --- | --- |
| Message body, inbox, mention inbox, delivery/read status, topic sequence | MongoDB | Primary message store and fan-out source |
| Users, groups, group members, conversation summaries | PostgreSQL | Identity, membership and per-user list materialization |
| Agent definitions, runs, checkpoints, steps, approvals, usage/quota, audit | PostgreSQL | Durable control plane and accounting |
| Bots, bot tokens, webhooks, deliveries | PostgreSQL | External bot control plane |
| Sessions, gateway registry, group-member cache, seq leases | Redis | Ephemeral coordination/cache |
| Transport | Kafka | Decouples gateway publish from msgworker persistence/push |

Message content is not written to PostgreSQL. `internal/im/storage/mongo` contains the message, inbox and outbox implementations; PostgreSQL is not on the Mongo persistence path.

### Per-message path after the coalescing change

| Step | PostgreSQL involvement | Notes |
| --- | --- | --- |
| WebSocket auth | **None** | `internal/gateway/handler_auth.go` validates the JWT locally. |
| Publish → Kafka ACK | **None** | Gateway only validates rate limit/authorization and produces to Kafka. |
| Mongo persist + seq + push | **None** | Msgworker writes MongoDB and pushes through Redis/gateway. |
| Group member lookup | **Cache hit normally; PG on miss** | `internal/im/group/members.go`: 5s in-process L1, 24h Redis L2, PG on cold miss. |
| Bot detection | **Cache hit normally; PG on miss** | `internal/im/group/bot_index.go`: refreshed every 30s, negative cache 30s, batched query on miss. |
| Conversation summary | **Async, coalesced** | `internal/im/app/conversation_coalescer.go`: one bounded flush per topic every 100ms, then a multi-row upsert. |
| Conversation list | **PG read** | `ListConversations`; called on app mount and when a push arrives for a conversation with no local metadata. |
| HTTP mark-read | **PG write** | `MarkConversationRead` → `conversations.last_read_seq/unread_count`; user action, not per delivered message. |
| WS read receipt | **MongoDB** | `internal/gateway/handler_receipt.go` updates Mongo delivery/read status. |
| Login / register / user search | **PG read/write** | Low QPS; login/register are rate-limited, and bcrypt is usually the auth CPU bottleneck, not PG. |
| Group create/list/add/remove | **PG read/write** | Low QPS relative to messages. |
| Agent run admission/execution | **PG, separate consumers** | Run queue/lease/quota/checkpoints/steps; not on the IM ACK path. |
| Audit / audit outbox | **PG append, separate** | Best-effort synchronous insert with durable `audit_outbox` fallback; relay runs in agent-worker. |
| Bot deliveries | **PG, separate worker** | `bot_deliveries` claim/retry; not on the IM message path. |

OpenFGA is a separate datastore in the compose stack. The publish path reads it for topic authorization, and image/file messages also write OpenFGA tuples via `SetFileSharedTopic`; that is not Nonoka's PostgreSQL workload. If production consolidates OpenFGA onto the same cluster, count both its connections and its tuple writes separately.

Agent and audit write volume is run-driven, not message-driven. Each agent run does a run insert/session upsert, claim/heartbeat/lease updates, checkpoint writes (`bytea`), step/citation/tool-invocation rows, and usage events. Quota admission (`ClaimRunWithQuota` / `EnqueueRunWithQuota` in `internal/data/agent/quota.go`) serializes per user and per agent with transaction-scoped advisory locks; it is a control path, not a throughput path. At a 1–5% trigger rate on 3k msg/s that is roughly 30–150 runs/s; at tens of writes per run it is low-thousands of writes/s, and checkpoint size drives WAL/TOAST more than row count. Audit and outbox are append-only and lower volume. Measure them separately: if agent checkpoint traffic starts competing with IM conversations, partition checkpoints/usage first, then isolate the agent schema/database.

The important consequence: **the gateway ACK and message delivery latency do not wait for PostgreSQL.** The conversation summary is eventually consistent with a target freshness of roughly one flush interval plus one upsert. A dropped summary update is repaired by the next message for that topic; the coalescer exposes `nonoka_msgworker_conversation_updates_dropped_total` for this case.

### What the coalescer does and does not remove

The coalescer turns "one upsert per message" into "one upsert per active topic per 100ms". It does **not** remove the per-recipient row cost. The SQL in `internal/data/im/conversation.go` is still:

- one `INSERT ... ON CONFLICT (user_id, topic) DO UPDATE` per chunk of up to 500 recipients;
- one heap tuple and at least one index entry per recipient, because `updated_at` is indexed by `idx_conversations_user_updated_at (user_id, updated_at DESC)` and changes whenever the summary advances;
- because an indexed column changes, these updates are normally **not HOT** updates, so they create index write amplification and dead tuples.

So the PostgreSQL write rate per topic is bounded by the flush rate, not by the message rate:

```text
per topic:  rows_per_second ≤ flushes_per_second × recipients
total:      Σ over active topics of
            min(topic_message_rate, flushes_per_second) × recipients
```

At the default 100ms flush interval, one hot topic can write at most 10 upserts per second. For P2P, that is at most 20 rows/s per active topic. For a 1,000-member group, one flush writes 1,000 rows (two statements at the 500-row chunk size), so the group is capped at ~10k rows/s no matter whether it carries 10 or 1,000 messages per second. **The scaling risk is the number of concurrently active large groups, not raw message rate.** Ten active 1,000-member groups can produce ~100k rows/s; that is the range where vacuum, index write amplification and WAL can become the bottleneck.

The lab data shows the same effect: before coalescing, a 100-member group at 100 msg/s produced 10k conversation rows/s and consumed ~31% of msgworker CPU / ~16% of wall time (`docs/benchmarks/reports/2026-11-im-baseline.md`). After coalescing, the same group at 195 msg/s completes, because the flush rate caps the row rate.

**HTTP ingress caveat.** The statement above is for the WebSocket path used by the web app and SDK. `POST /v1/message/send` also exists, and the HTTP server wraps it in `httpapi.Idempotency`: if the client sends an `Idempotency-Key`, each request does a PostgreSQL `idempotency_keys` begin/complete. An HTTP-heavy or bot-heavy ingress therefore has an extra PostgreSQL row lifecycle per message that the WS path does not. Budget it separately; do not assume every message in the system costs only a conversation upsert.

Other exceptions worth knowing:

- `MessageService.upsertConversations` falls back to a synchronous upsert if `ConversationQueue` is nil. Production msgworker always wires the coalescer (`cmd/msgworker/main.go`), but tests/embedders can hit the fallback.
- If Redis is unavailable, group membership falls through to PostgreSQL on every L1 miss (the L1 TTL is 5s per group and process). That turns a cache outage into repeated database reads, especially with many active groups.
- The coalescer has a bounded topic map (default 100,000). When full, it drops summaries rather than blocking Kafka; the next message repairs them.

---

## 2. Topology options

These options solve different problems. They are not alternatives on one axis.

| Option | Solves | Does not solve | Operational cost | Fit for this repo |
| --- | --- | --- | --- | --- |
| Single primary | Simplest write path; one consistent system of record | HA, connection fan-in, read scale, write scale beyond one host | Low: 1 DB host + backups | Fine for dev/lab; production SPOF |
| Single primary + PgBouncer | Connection fan-in, pool churn, reconnect storms, failover connection draining | HA, write scale, read scale | Low–medium: 1–2 poolers, one more hop, migration bypass | **Recommended now** |
| Streaming replica / hot standby | HA/DR, fast promotion, read offload, backup source | Write scale; automatic failover by itself; read-after-write consistency if reads are routed blindly | Medium: 1 extra host, replication monitoring, failover runbook | **Recommended for production HA** |
| Patroni (or repmgr) | Automated failover/switchover, topology/config management, synchronous modes | Write scale; read routing; connection pooling; backups | Medium–high: DCS/quorum (Patroni), fencing, HAProxy/VIP, more failure modes | Use if self-hosting HA; managed HA is cheaper operationally |
| Citus / sharding | Write/storage scale beyond one node; multi-tenant isolation | HA by itself; cross-shard transactions; simple group fan-out | High: coordinator/workers, shard-key lock-in, rebalancing, schema changes | **Not justified at this target** |
| Multi-primary / active-active | Theoretically write scale and availability | Conflict resolution, sequence coordination, consistency | Very high | Not recommended |

### Notes on each option

**Single primary.** A modern NVMe-backed primary can typically absorb thousands of batched conversation upserts per second. The lab already did ~10k row updates/s for a 100-member group before coalescing, while remaining functional. The failure mode is availability, not steady-state throughput: host loss means downtime and restore from backup.

**Single primary + PgBouncer.** PgBouncer multiplexes many client connections onto a small server pool. Transaction pooling is the right mode for this application because every repository call is a short transaction and the code does not rely on session state. PgBouncer does **not** provide failover or read splitting — its own FAQ says it has no internal failover-host configuration or detection. It also breaks session-level advisory locks, session-level `SET`/`RESET`, `LISTEN`, `WITH HOLD` cursors and SQL-level prepared statements in transaction mode. Migrations use a session-level `pg_advisory_lock`, so they must bypass the pooler. `SET LOCAL` inside a transaction is fine and is used by the audit purge path.

**Streaming replica / hot standby.** A hot standby is a read-only copy that can be promoted. It gives HA/DR and a place to run reporting/backup reads. It does not increase write capacity. Asynchronous replication means a failover can lose recently committed transactions; Patroni's documentation is explicit that the amount is bounded by `maximum_lag_on_failover` plus the last `ttl` seconds of WAL. For this repo, losing the last few conversation summaries is usually acceptable because they are derived from MongoDB messages and self-heal; losing the last few agent side-effect or audit records is less acceptable, so treat those separately if RPO matters.

**Patroni.** Patroni automates leader election, promotion, switchover and configuration using a DCS (etcd, Consul, ZooKeeper or the Kubernetes API). It needs a quorum, a fencing story to prevent split-brain, and a router (HAProxy/VIP/DNS) so clients find the new primary. It supports asynchronous, synchronous and quorum commit modes, and it can manage Citus. The price is more moving parts: DCS, Patroni REST API, HAProxy, watchdog, and runbooks.

**repmgr.** repmgr is a lighter alternative: a PostgreSQL extension plus `repmgrd` on each node, with automatic failover, witness support and `repmgr standby switchover`. It does not need an external DCS, but it still needs fencing and a router, and its failover scripts are more manual than Patroni's. For a small team that wants "primary + standby, automatic promote" without etcd, repmgr is a reasonable middle ground.

**Citus / sharding.** Citus distributes tables across worker nodes. It is a good fit for multi-tenant SaaS, real-time analytics and schema-based microservices. It is a poor fit when a single logical operation touches many tenants or when the workload would fit on one node: Citus's own documentation lists "when you do not expect your workload to ever grow beyond a single Postgres node" as a case where Citus is unnecessary, and warns that workloads requiring a large flow of information between worker nodes are "not generally performant". A group message that updates one conversation row per member is exactly that kind of cross-shard fan-out if conversations are sharded by `user_id`.

**Multi-primary / active-active.** PostgreSQL does not provide conflict-free multi-primary writes. Running two writable primaries for the same tables requires application-level conflict resolution and global sequence coordination that this codebase does not have. Do not use it for IM conversations.

---

## 3. Concrete recommendation for 1k–3k msg/s self-hosted

### Deploy now

```text
gateway / msgworker / agent-worker / bot-worker
                  │
        PgBouncer × 2 (transaction pooling)
                  │
        HAProxy/VIP or managed writer endpoint
                  │
        PostgreSQL primary (NVMe, dedicated host)
                  │  streaming replication
        PostgreSQL hot standby (different AZ/failure domain)
                  │
        PITR backups to object storage (pgBackRest / Barman / WAL-G)
```

The layer order is flexible: HAProxy can sit in front of PgBouncer (route clients to the pooler on the current primary's host) or behind it (PgBouncer's server connections go through HAProxy). What matters is that role-aware routing happens between the pooler and PostgreSQL, and that PgBouncer is told to reconnect after a promotion.

PostgreSQL 15 (the compose image) works. PostgreSQL 17/18 is a better default for a new deployment because it has better I/O/checkpoint observability and vacuum behavior, but do not combine a major-version upgrade with the scale push: upgrade first, then benchmark. The topology decision below does not depend on the version.

Minimum production shape:

1. **One primary + one hot standby.** Same major version, same CPU/RAM class, separate failure domain. Use `wal_level=replica`, replication slots, `hot_standby=on`. Keep `hot_standby_feedback=on` if the standby serves queries, and monitor `pg_stat_database_conflicts`. Monitor `pg_replication_slots` retained WAL: a disconnected standby with a slot can fill the primary's disk.
2. **Automated failover.** Use a managed HA service if cloud is allowed; otherwise Patroni (3-node DCS, HAProxy/VIP) or repmgr (witness + fencing). A standby without an automated promotion path is a backup, not HA.
3. **PITR backups.** Streaming replication is not a backup. Take base backups from the standby and archive WAL to object storage. Test a restore into a separate environment; an untested backup is not a recovery plan.
4. **PgBouncer in front.** Two instances (sidecars or a small HA pair) so the pooler is not a new SPOF. Transaction pooling with `max_prepared_statements` enabled for pgx/GORM.
5. **Migrations out-of-band.** Set `DB_MIGRATE=off` on every application replica and run `nonoka-migrate` (or one process with `DB_MIGRATE=on`) directly against PostgreSQL, never through transaction pooling. The migration runner takes a session-level advisory lock (`internal/data/migrate.go`), which transaction pooling cannot pin to one backend.
6. **Pool and query limits.** Set `conn_max_lifetime` to a bounded value (for example 10–30 minutes) so credential rotations and topology changes drain; failover itself is detected by connection errors, not by lifetime. Set `max_idle_conns` at roughly 20–30% of `max_open_conns`, `statement_timeout` to 5–10s, `lock_timeout` to 1–2s, and `idle_in_transaction_session_timeout` to 30–60s at the role or DSN level. These bound a stuck query before it becomes a pool-wide outage.
7. **Monitoring and alerts.** At minimum: pool saturation, conversation flush drops/latency, autovacuum progress/dead tuples, checkpoint/WAL rate, replica lag, disk space, and `pg_stat_activity` waits.

### Starting PostgreSQL settings

Use `deploy/compose/postgres/postgresql.conf` as the review checklist, not the compose defaults. The compose demo uses very small buffers; a dedicated production host should start around:

| Setting | Starting point | Why |
| --- | --- | --- |
| `shared_buffers` | 25% of RAM | Working set for hot tables/indexes |
| `effective_cache_size` | 50–75% of RAM | Planner hint only |
| `work_mem` | 8–16MB | Many connections; watch `temp_bytes` |
| `maintenance_work_mem` | 512MB–1GB | Vacuum/index builds |
| `max_wal_size` | 8–16GB | Absorb write bursts, fewer checkpoints |
| `checkpoint_timeout` | 15min | Smooth checkpoint I/O |
| `wal_compression` | on | Reduce WAL bandwidth |
| `random_page_cost` | 1.1 on SSD | Avoid over-preferring sequential scans |
| `effective_io_concurrency` | 200 on NVMe | Planner I/O concurrency |
| `max_connections` | 300 with PgBouncer; 500 only if direct and memory allows | Backends cost memory |
| `autovacuum_vacuum_scale_factor` | 0.05 or lower on `conversations` | High-churn table |
| `autovacuum_analyze_scale_factor` | 0.02 or lower | Keep plans fresh |
| `track_io_timing` / `pg_stat_statements` | on | Required to diagnose the real bottleneck |

The example file sets `max_connections=300`; `docker-compose.scale.yml` overrides it to 500. With a pooler, 200–300 real backends is usually better than 500: each backend consumes memory, and 500 is a ceiling, not a target. On a 16GB host, 500 backends plus `shared_buffers=4GB` leaves little headroom for page cache and burst sorts.

**Sizing.** For this target, start at 4–8 vCPU / 16–32GB RAM / local NVMe for both primary and standby. The compose README's 4 vCPU / 12GB row is a floor, not a target. Scale RAM and disk IOPS before CPU: batched conversation upserts are WAL/IO-bound, not CPU-bound.

### Application-side settings that matter more than topology

- `configs/config.scale.yaml`: gateway/msgworker `max_open_conns: 50`, `max_idle_conns: 10`, `conn_max_lifetime: 1800s`.
- `configs/agent-worker.yaml` and `configs/bot-worker.yaml`: `max_open_conns: 30`, `max_idle_conns: 5`, `conn_max_lifetime: 1800s`.
- `internal/data/data.go` defaults to 200/50/30m if the config omits values. Always set them explicitly per process.
- If you run direct (no pooler) against the current 500 ceiling, 20 connections per gateway/msgworker and 20 per agent/bot worker gives 280 for the 10k shape and leaves headroom; 50 is a burst allowance, not a requirement. Against a 300 ceiling, use a pooler or fewer replicas. If you run a pooler, keep the application pools generous and let PgBouncer cap the server side.

### Defer

| Item | Defer until | Why |
| --- | --- | --- |
| Read replica for application queries | Primary read CPU > ~50–60%, or reporting/agent history interferes with IM latency | The HA standby already provides a read endpoint; this row is about routing application queries to it, not about having a standby |
| Table partitioning | Thresholds in §6 | Partitioning adds planning/DDL complexity but does not add write capacity |
| Citus / sharding | Sustained write or data volume beyond one primary, or multi-tenant/regional isolation | Large-group fan-out crosses shards; fix the fan-out model first |
| Synchronous replication / `remote_apply` | RPO=0 requirement for audit/agent state | Adds write latency and can block writes when a standby is unavailable |
| Multi-primary | Almost never for this schema | No conflict resolution or global sequence design |
| A second PostgreSQL cluster for agents | Agent checkpoint/usage traffic competes with IM conversations and partitioning is not enough | Separate database/schema is a simpler first step than a second cluster |

---

## 4. Connection budget math

### Definitions

```text
N_client = Σ (replicas_i × max_open_conns_i)
N_server = poolers × min(max_db_connections, default_pool_size + reserve_pool_size)

direct safe:  N_client + admin/monitor headroom ≤ 0.7 × max_connections
pooled safe:  N_server + admin/monitor headroom ≤ 0.7 × max_connections
              N_client ≤ poolers × max_client_conn
```

`max_open_conns` is a per-process upper bound, not a reservation, but a burst across all replicas can still exhaust `max_connections`.

**OpenFGA is also a PostgreSQL client.** The compose stack gives it a separate `openfga-postgres`, so it is not in the table below. If production consolidates OpenFGA onto the same cluster, add its datastore pool (typically tens of connections) to `N_client` and give it its own pool/alias; do not let it silently consume the Nonoka headroom.

### Current defaults

| Process      | Pool | Replicas | Connections |
| ------------ | ---: | -------: | ----------: |
| gateway      |   50 |        2 |         100 |
| msgworker    |   50 |        3 |         150 |
| agent-worker |   30 |        1 |          30 |
| bot-worker   |   30 |        1 |          30 |
| **Total**    |      |          |     **310** |

310 / 500 = 62% of `max_connections`. That is already close to the 70% safety line. At 4 msgworkers it becomes 360 (72%); at 6 msgworkers 460 (92%); at 7 msgworkers 510, which exceeds the 500 hard limit before any admin session. If you follow the `max_connections=300` recommendation without a pooler, even the current 310 does not fit; pool or lower the pools first. This is why the scale compose README explicitly calls out the budget and why PgBouncer exists as an opt-in profile.

### 10k online, direct, with the current 50/30 pools

Assume 4 gateways (2 active + 2 for N+2/failure domains), 6 msgworkers, 2 agent workers, 2 bot workers:

| Process      | Pool | Replicas | Connections |
| ------------ | ---: | -------: | ----------: |
| gateway      |   50 |        4 |         200 |
| msgworker    |   50 |        6 |         300 |
| agent-worker |   30 |        2 |          60 |
| bot-worker   |   30 |        2 |          60 |
| **Total**    |      |          |     **620** |

620 / 500 = 124%. Direct connection is not viable at this shape. You can fit by lowering every pool to 20 (280 total, 56%), but you lose burst headroom and make reconnect storms and failover worse. A pooler is the better answer.

### 10k online with two PgBouncers

| Item                                                 |             Value |
| ---------------------------------------------------- | ----------------: |
| Application client connections (`N_client`)          |               620 |
| PgBouncer instances                                  |                 2 |
| `max_client_conn` per pooler                         |              1000 |
| `max_db_connections` per pooler (hard cap)           |               100 |
| `default_pool_size` + `reserve_pool_size` per pooler |      50 + 10 = 60 |
| Server connections worst case (`N_server`, 2 × 60)   |               120 |
| Admin/monitoring/backup headroom                     |             20–30 |
| Total against `max_connections=500`                  | ~140–150 (28–30%) |

Two poolers at 60 server connections each leave roughly 350 connections for migrations, `pg_dump`, monitoring, and unexpected bursts. That is the intended shape. If you follow the `max_connections=300` recommendation instead of the compose ceiling of 500, the same 120 server connections plus 30 headroom use 50%, leaving 150 slots. If you raise `default_pool_size` to 80–100, recalculate: the hard cap `max_db_connections` is not a target, and 2 × 100 pool connections would use 200 of the 500 slots.

Sixty server connections per pooler is a starting point, not a hard ceiling. For N+1, verify that one surviving pooler can carry the observed active concurrency; 80 is often a better steady-state value for 10k online. Raise `default_pool_size` only after checking `max_db_connections` and PostgreSQL headroom, and watch `cl_waiting`/`maxwait` rather than guessing.

**Sidecar caveat.** The math above is for two shared poolers. If every application pod gets its own PgBouncer sidecar, the server count is `sidecars × (default_pool_size + reserve_pool_size)`. Fourteen sidecars at 60 would try to open 840 server connections and blow the budget. In a sidecar topology, size each sidecar at 5–10 server connections (the app pool can still be 20–50), or centralize the poolers.

**Do not stop at `default_pool_size=25` by accident.** PgBouncer's `default_pool_size` is per user/database pair, not per application. In the compose topology all Nonoka processes use the same `nonoka` database and user, so one pooler's 25-connection default is shared by gateways, msgworkers, agent and bot workers. For this workload, use 40–60 with `reserve_pool_size=10`, and cap the total with `max_db_connections`. If you want to isolate IM conversation writes from agent checkpoint/audit traffic, create separate database aliases (for example `nonoka_im` and `nonoka_agent`) with separate pools and users; that is more useful than a larger single pool.

### Recommended PgBouncer settings for this target

| Setting | Value | Reason |
| --- | --- | --- |
| `pool_mode` | `transaction` | Short repositories; maximum reuse |
| `max_client_conn` | 1000 | Covers 620 app clients plus headroom |
| `default_pool_size` | 40–60 | Shared by all app processes; enough for 4–6 msgworkers + workers |
| `min_pool_size` | 5–10 | Warm pool after idle periods |
| `reserve_pool_size` | 10 | Burst capacity |
| `reserve_pool_timeout` | 3s | Use reserve only under sustained wait |
| `max_db_connections` | 100–150 per pooler | Hard cap on real PostgreSQL backends |
| `max_prepared_statements` | 500 (not 200) | GORM generates many unique `IN (...)` statement shapes; 200 can churn |
| `server_idle_timeout` | 60s | Recycle after failover |
| `server_lifetime` | 1800s | Recycle server connections; keep it within your acceptable stale-connection window after failover |
| `query_wait_timeout` | 5–10s | Bound queueing below the app's request timeouts |
| `auth_type` | `scram-sha-256` | No plaintext passwords |

Notes:

- PgBouncer does not do failover. Point it at a VIP/HAProxy that follows the primary, or reload/`RECONNECT` it after a promotion.
- A single PgBouncer in front of a single primary is not HA; it is a new SPOF. Run two, or put one on each application node.
- Do not route migrations through transaction pooling. The migration runner uses `SELECT pg_advisory_lock(...)` on a dedicated connection.
- `max_prepared_statements` requires PgBouncer >= 1.21 and is a global cache of unique query strings. Dynamic `IN` lists and multi-row upserts create several shapes; monitor `SHOW STATS` and raise the cache before switching to simple protocol.

---

## 5. When a read replica is useful, and how to route reads safely

### Useful read classes

| Read | Replica-safe? | Reason |
| --- | --- | --- |
| Admin dashboards, usage/cost reports, audit browsing | **Yes** | Analytics; stale by seconds is acceptable |
| Agent run history, steps, citations, tool invocations | **Yes** | Historical detail; not used for admission |
| Backups / base backups | **Yes** | Prefer the standby to offload the primary |
| Bulk exports / analytics scans | **Yes** | Background jobs; tolerate lag |
| Login / register / refresh / user search | **No** | Register→login and profile changes are read-after-write |
| Conversation list after send or mark-read | **No** | User expects their own unread/read state immediately |
| Group list after create/add/remove | **No** | Same read-after-write issue |
| Agent quota admission, run claim, outbox claim, idempotency checks | **No** | Must see the latest committed state and take locks |
| Any `UPDATE ... RETURNING`, advisory lock, or transaction | **No** | Writes always go to the primary |

### Routing options, least risky first

1. **Keep the application on the primary; use the standby only for explicit reporting/backup connections.** No code change, no read-after-write risk. This is the right default for 1k–3k msg/s. The standby still provides HA and a backup source.
2. **Add a separate read handle for specific repositories.** Use a second `*gorm.DB` (or GORM's `dbresolver` plugin) only for admin/reporting/agent history queries. Keep conversation, auth, group and all claim/outbox paths on the write handle. This requires a `read_source` config and DI changes; it is a small, explicit change, not a global read/write split. Size the read pool separately and small (for example 5–10 connections per process); do not clone the 50-connection write pool, or you double the connection budget.
3. **Use a SQL-aware proxy (for example Pgpool-II) only if you really need statement-level splitting.** PgBouncer and HAProxy are node-role routers; they do not inspect SQL and will not split reads from writes. Mattermost's own documentation makes this point: a node-role proxy/VIP sends everything to the primary unless the application performs the split.
4. **Sticky primary / causal consistency.** If reads must be offloaded but read-your-writes must hold, pin a user to the primary for a short window after a write, or track the write LSN and wait for the replica to replay it (`pg_last_wal_replay_lsn() >= lsn`). The latter is correct but adds a round trip and complexity; it is not worth it for a chat list.

### Read-after-write rules for this repo

- `MarkConversationRead` writes `last_read_seq/unread_count`; the next `ListConversations` must see it. Keep that path on the primary, or make the user sticky to the primary for a few seconds after the write.
- `CreateGroup`/`AddMember` followed by `ListMyGroups` must see the new group. Keep group mutations and the immediately following list on the primary.
- Registration followed by login must see the new user. Keep auth on the primary.
- Conversation summary upserts are already asynchronous, so the client cannot expect strict read-after-send anyway. That does **not** make it safe to read a stale replica immediately after an HTTP mark-read.
- Agent history and admin reports can tolerate a lag of seconds. Use them as the first replica workloads.
- If replica lag exceeds a threshold (for example 2 seconds), fail reads back to the primary with a circuit breaker rather than serving stale data indefinitely.
- Set `hot_standby_feedback=on` if long reporting queries run on the standby, and monitor `pg_stat_database_conflicts`; otherwise replay can cancel queries or lag can grow.

### Do not break the write path

Writes must never go to a replica, even accidentally. If you use a multi-host DSN, use `target_session_attrs=read-write` (pgx supports it) so a promoted standby is selected and a demoted primary is rejected. If you use a VIP, make sure it follows the primary role, not just "the first host that answers".

---

## 6. When partitioning or sharding becomes necessary

### Partitioning is not sharding

Partitioning splits a large table into smaller physical pieces on **one primary**. It helps with vacuum, index size, partition pruning and retention (`DROP TABLE`/`DETACH PARTITION` instead of bulk `DELETE`). It does not add write capacity and does not remove the per-recipient row cost of a large group message.

PostgreSQL's own rule of thumb is that partitioning is worthwhile when a table would otherwise be very large — roughly, larger than the database server's physical memory. Use that as a starting point, not a hard threshold.

### Rough thresholds by table

| Table | Growth driver | Partition when | Strategy | Notes |
| --- | --- | --- | --- | --- |
| `conversations` | 1 row per user per topic | ~50M rows, or table+indexes > ~50% RAM / >100–200GB, or autovacuum cannot keep up | `HASH(user_id)` into 16–32 partitions; or by tenant if multi-tenant | Unique `(user_id, topic)` includes the hash key, so it is compatible. This does **not** fix large-group fan-out. |
| `users` | 1 row per account | ~10M+ rows only if operational need | Usually none | Small rows, unique username index |
| `groups`, `group_members` | 1 row per group/membership | ~100M memberships or index bloat | Usually none; consider hash(group_id) only at extreme size | Membership reads are cached; writes are low QPS |
| `agent_runs` | 1 row per triggered run | ~20–50M rows or >50–100GB | Monthly `RANGE(created_at)`; retain 90–180 days | Keep recent partitions hot; archive/drop old ones |
| `agent_run_steps`, `agent_usage_events`, `agent_tool_invocations`, `agent_run_citations` | 10–100+ rows per run | ~100M rows or >100GB, or retention deletes are slow | Monthly `RANGE(created_at)` or `HASH(run_id)`; drop old partitions | Append-heavy; partition + retention is a big win |
| `agent_checkpoints` | 1 row per checkpoint, `bytea` payload | >50–100GB or purge lag | Partition by `created_at`/`expires_at`; TTL purge | Large values stress TOAST/WAL more than row count |
| `audit_events` | Append-only, one row per sensitive action | ~50–100M rows or compliance retention | Monthly `RANGE(created_at)`; drop old partitions | Current append-only trigger and retention purge become simpler |
| `bot_deliveries` | 1 row per mention/DM delivery | ~10–50M rows or purge lag | Monthly `RANGE(created_at)`; purge succeeded | Unique `(bot_id, event_id)` must include the partition key if partitioned; plan for that |
| `idempotency_keys` | TTL rows | Purge/cleanup lag | No partition; index cleanup | Small, TTL-driven |

**Unique-constraint constraint.** PostgreSQL requires every unique constraint on a partitioned table to include the partition key. This directly affects:

- `conversations (user_id, topic)` — compatible with `HASH(user_id)`, not with `RANGE(created_at)`;
- `agent_runs (event_id, agent_id)` — a monthly `RANGE(created_at)` partition cannot enforce global uniqueness unless `created_at` is added to the key;
- `agent_usage_events (run_id, attempt_id, step)` and `agent_tool_invocations (run_id, tool_call_id)` — same problem; prefer `HASH(run_id)` if global idempotency matters;
- `bot_deliveries (bot_id, event_id)` — same problem.

The table's **primary key** must also include the partition key. Today `conversations.id` and `agent_runs.id` are standalone `bigserial` primary keys; partitioning by `user_id` or `created_at` requires changing them to composite keys (for example `(id, user_id)` / `(id, created_at)`) or dropping the surrogate primary key. The application looks up conversations by `(user_id, topic)` and runs by `id`, so this is a real schema/API migration, not just a DDL flag.

Rule of thumb: partition by **time** when global uniqueness does not matter and retention is the goal; partition by **hash of the identity key** when idempotency/uniqueness is more important than cheap retention. Do not mix the two without redesigning the unique keys.

### Sharding thresholds

Sharding (multiple writable primaries) becomes a conversation when the write/data conditions hold:

- sustained conversation row writes are in the **20k–50k/s** range or higher, and `pg_stat_all_tables.n_tup_upd`, WAL rate, checkpoint latency and autovacuum are at their practical limit;
- `conversations` is **>500M–1B rows** or the hot set is **multi-TB** and partitioning plus retention no longer keeps vacuum/index maintenance inside the SLO;
- a single primary's CPU/IO cannot be fixed by hardware, pooler, read replica or fan-out redesign;

or when there is a hard multi-tenant/regional isolation requirement that a single database cannot satisfy.

For this repo, the first response to large-group write amplification should be an application-model change, not a database cluster:

- keep **one group summary row** per group instead of one row per member, and maintain per-user unread/read state in Redis or a compact per-user table;
- or materialize per-user summaries asynchronously in batches, with a bounded queue and per-user catch-up, instead of writing N rows per flush on the consume path;
- or cap the per-flush recipient batch and let the next flush catch up, while keeping the group-level summary exact.

These changes reduce PostgreSQL writes by orders of magnitude for large groups and are cheaper than Citus.

### If you do shard

- Shard `conversations` by **`user_id`**, not by `topic`: a group topic spans many users and would create a hot shard and cross-shard fan-out.
- Keep `users`, `groups` and `group_members` as global/reference data, or replicate them to every shard.
- Make group fan-out asynchronous: the msgworker already consumes from Kafka; it can write per-shard batches without holding a cross-shard transaction.
- Accept that admin/reporting queries become cross-shard or need a separate analytics store.
- Citus schema-based sharding (one schema per tenant) is a better fit for multi-tenant SaaS than hashing one global IM domain. For a single large tenant, Citus does not remove the group fan-out problem.

---

## 7. Benchmark and verification checklist

First make the correctness gates green (`make test`, `make test-release-gate`). Then do not accept "it compiles and the unit tests pass" as capacity evidence: measure with the real infrastructure from `docker-compose.test.yml` or a production-like staging stack.

### A. Application-level load

Use `make loadtest` / `bin/loadtest` (see `test/loadtest/README.md`). Prepare tokens once with `-setup-only -tokens-out`, then run measured scenarios:

| Scenario | Shape | What it proves |
| --- | --- | --- |
| P2P 1k msg/s | 1000 users × 1 msg/s | Baseline target; compare with the lab's ~950 msg/s result |
| P2P 3k msg/s | 3000 users × 1 msg/s or 1000 × 3 msg/s | Gateway/Kafka/msgworker headroom; watch per-connection rate limit |
| Group 100 members | 100 users × 2 msg/s (~20k push/s) | Conversation fan-out and push path |
| Group 500 members | 500 users × 0.2–0.5 msg/s | Coalescer behavior under large fan-out |
| Group 1000 members | 1000 users × 0.05–0.1 msg/s (50–100 msg/s total; use multiple load generators) | The real stress case for `conversations` rows/s |
| 10k idle + 1k msg/s | 10k WebSocket connections, 1k msg/s | Connection memory/FD/heartbeat behavior |
| 10k reconnect storm | Disconnect/reconnect all clients | Auth, Redis, dispatch, PG pool churn |

Group scenarios are deliberately below 3k msg/s aggregate: a 1,000-member group at 100 msg/s already produces ~100k push/s, so the goal there is fan-out and PostgreSQL row pressure, not the aggregate message target.

Measure: ACK p50/p99, push/receipt p99, completion %, Kafka lag, gateway CPU/RSS/FDs, msgworker CPU, PostgreSQL CPU/IO, and conversation coalescer metrics.

### B. PostgreSQL microbenchmark

`pgbench`'s default TPC-B script is not representative. Write a custom script that mirrors the real multi-row `INSERT ... ON CONFLICT` from `internal/data/im/conversation.go` for row counts of 2, 20, 100 and 500, and run it against a restored copy of production data:

```bash
pgbench -c 32 -j 8 -T 300 -f conversations.sql nonoka
```

Record TPS, latency, WAL bytes/s, checkpoint frequency and temp file usage. Use `-c 16/32/64` to find the knee; do not assume more clients means more throughput. This isolates PostgreSQL from Go/Kafka/Mongo noise.

### C. PostgreSQL and PgBouncer metrics

```sql
-- Write amplification, dead tuples, autovacuum progress
SELECT relname, n_tup_ins, n_tup_upd, n_tup_hot_upd,
       n_dead_tup, last_autovacuum, autovacuum_count
FROM pg_stat_all_tables
WHERE relname IN ('conversations','agent_runs','agent_run_steps',
                  'agent_usage_events','audit_events','bot_deliveries');

-- Active sessions / waits: connection saturation and lock contention
SELECT state, wait_event_type, wait_event, count(*)
FROM pg_stat_activity
GROUP BY 1,2,3
ORDER BY 4 DESC;

-- Replication health
SELECT client_addr, state, sent_lsn, replay_lsn, replay_lag
FROM pg_stat_replication;

-- Database-level health
SELECT xact_commit, blks_hit, blks_read, temp_bytes, deadlocks
FROM pg_stat_database
WHERE datname = 'nonoka';

-- Top statements by total time
SELECT query, calls, total_exec_time, mean_exec_time, rows
FROM pg_stat_statements
ORDER BY total_exec_time DESC
LIMIT 20;
```

Also check `pg_stat_wal` and `pg_stat_database_conflicts` on the standby. PostgreSQL 16+ adds `pg_stat_io`; PostgreSQL 17+ adds `pg_stat_checkpointer`. The compose image is PostgreSQL 15, where checkpoint/background-writer data is in `pg_stat_bgwriter` instead. Use the view that exists on your version rather than copying a monitoring query blindly.

PgBouncer:

```sql
SHOW POOLS;   -- cl_active, cl_waiting, sv_active, sv_idle, sv_used, maxwait
SHOW STATS;   -- total_wait_time, total_query_time, avg_query_count, bytes
SHOW SERVERS; -- which server connections are open
```

Alert on sustained `cl_waiting > 0`, growing `maxwait`/`total_wait_time`, or `sv_active` pinned at `default_pool_size`.

### D. Application metrics and pool observability

The repo already exposes conversation-coalescer metrics:

- `nonoka_msgworker_conversation_updates_flushed_total`
- `nonoka_msgworker_conversation_flush_seconds`
- `nonoka_msgworker_conversation_pending_topics`
- `nonoka_msgworker_conversation_updates_dropped_total`

It does **not** currently export `database/sql` pool stats. Add a small collector (or a periodic log line) for:

- `OpenConnections`, `InUse`, `Idle`
- `WaitCount`, `WaitDuration`
- `MaxIdleClosed`, `MaxLifetimeClosed`

These are the fastest way to distinguish "PostgreSQL is slow" from "the application pool is too small" or "PgBouncer is queueing".

### E. Failover and recovery drills

1. Kill the primary under load. Measure error rate, time to new primary, time for app pools to reconnect, and whether any client sees split-brain writes.
2. Repeat with `target_session_attrs=read-write` or the VIP/HAProxy path; verify the old primary is fenced and does not accept writes.
3. Restore a PITR backup into a separate cluster/instance. Measure RTO and verify `conversations`, `agent_runs`, `audit_events` are consistent to the chosen point.
4. Restart all application replicas at once. Verify PgBouncer's client limit, `query_wait_timeout`, and PostgreSQL `max_connections` headroom.
5. Run the load test during a planned switchover. A topology that only works when nothing changes is not HA.

### F. Suggested acceptance criteria

These are starting points, not hard requirements:

- 3k msg/s sustained for 30 minutes with ACK p99 < 100–200ms and receipt p99 < 1s on production-like hardware;
- `conversation_updates_dropped_total` stays at 0;
- conversation flush p99 < 500ms and pending topics well below the 100k cap;
- PostgreSQL CPU < 60–70%, no sustained connection wait, and hot-path query p99 in the tens of milliseconds (no statement-timeout errors);
- replica lag < 1s during the test;
- autovacuum keeps `conversations` dead tuples bounded and does not run for minutes behind;
- failover completes within the documented RTO with no manual app restart.

---

## 8. Explicit answer

**A PostgreSQL scaling cluster is not necessary for this target.** One primary plus PgBouncer is sufficient for 1k–3k msg/s and 10k online, because:

- messages are stored in MongoDB; PostgreSQL does not persist message bodies;
- on the WebSocket path, the only per-message PostgreSQL write is the asynchronous, coalesced conversation summary, which is off the ACK/delivery path;
- the repo's own lab already sustained ~950 msg/s on one gateway/msgworker, and the pre-coalescing lab generated ~10k conversation row updates/s while the run still completed;
- at 3k msg/s the first thing to measure is group fan-out (active large groups × recipients per flush) and vacuum/index write amplification, not the number of PostgreSQL write nodes;
- sharding the global conversation table by `user_id` would make group fan-out worse, not better, because one group message would touch rows on multiple shards; schema-per-tenant sharding avoids that but does not help a single large tenant.

**A PostgreSQL HA cluster (primary + hot standby + automated failover + PITR) is necessary for production availability**, because a single primary is a single point of failure. That is not a throughput cluster; it is the minimum production topology. Use a managed HA service if possible; otherwise Patroni or repmgr plus a VIP/HAProxy and two PgBouncers.

**Revisit the architecture when** one or more of these is true:

- sustained conversation row writes exceed ~20k–50k/s after coalescing and large-group fan-out has already been redesigned;
- `conversations` exceeds ~500M–1B rows or the hot set is multi-TB and partitioning/retention no longer keeps vacuum inside the SLO;
- a single primary cannot meet the write SLO after hardware, pooler, read replica and fan-out fixes;
- multi-tenant or regional data isolation requires separate databases.

Until then: deploy primary + standby + PgBouncer, keep migrations direct, route reporting/agent-history reads to the standby only when measurements justify it, partition append-heavy agent and audit tables when they grow, and spend engineering effort on the large-group conversation model before spending it on a database cluster.

---

## References

PostgreSQL:

- High availability, load balancing and replication: https://www.postgresql.org/docs/current/high-availability.html
- Failover and split-brain/STONITH: https://www.postgresql.org/docs/current/warm-standby-failover.html
- Hot standby and query conflicts: https://www.postgresql.org/docs/current/hot-standby.html
- Table partitioning: https://www.postgresql.org/docs/current/ddl-partitioning.html
- Routine vacuuming / autovacuum: https://www.postgresql.org/docs/current/routine-vacuuming.html
- Heap-only tuples (HOT): https://www.postgresql.org/docs/current/storage-hot.html
- Asynchronous commit: https://www.postgresql.org/docs/current/wal-async-commit.html
- `pgbench`: https://www.postgresql.org/docs/current/pgbench.html
- Cumulative statistics / `pg_stat_activity`: https://www.postgresql.org/docs/current/monitoring-stats.html
- libpq multiple hosts / `target_session_attrs`: https://www.postgresql.org/docs/current/libpq-connect.html

PgBouncer:

- Features and pooling-mode compatibility: https://www.pgbouncer.org/features.html
- Configuration reference (`max_client_conn`, `default_pool_size`, `max_db_connections`, `max_prepared_statements`): https://www.pgbouncer.org/config.html
- FAQ (no internal failover, prepared statements, placement): https://www.pgbouncer.org/faq.html

Patroni / repmgr:

- Patroni documentation: https://patroni.readthedocs.io/en/latest/
- Patroni replication modes (async durability, synchronous mode): https://patroni.readthedocs.io/en/latest/replication_modes.html
- repmgr documentation: https://www.repmgr.org/docs/current/index.html

Citus:

- What is Citus? (when to use / when inappropriate): https://docs.citusdata.com/en/stable/get_started/what_is_citus.html

Comparable backends:

- Zulip PostgreSQL details (warm standby for DR, manual promotion): https://zulip.readthedocs.io/en/stable/production/postgresql.html
- Mattermost high-availability deployment (read replicas, 10k-user reference architecture): https://docs.mattermost.com/deployment-guide/server/high-availability-cluster-based-deployment
- Mattermost node-role vs SQL-aware proxy note: https://support.mattermost.com/hc/en-us/articles/51034153079700
- Temporal persistence (PostgreSQL supported; History Shards are the scale unit, and the shard count is fixed at cluster creation): https://docs.temporal.io/temporal-service/persistence
- GORM DBResolver for an explicit read handle: https://gorm.io/docs/dbresolver.html

Repository references:

- Conversation coalescer: `internal/im/app/conversation_coalescer.go`
- Conversation upsert SQL: `internal/data/im/conversation.go`
- Msgworker wiring and bot-index refresh: `cmd/msgworker/main.go`
- Group member L1/L2 cache: `internal/im/group/members.go`
- Pool configuration: `internal/data/data.go`; `configs/config.scale.yaml`, `configs/agent-worker.yaml`, `configs/bot-worker.yaml`
- Migration advisory lock: `internal/data/migrate.go`
- Connection budget and PgBouncer profile: `deploy/compose/README.md`
- PostgreSQL tuning checklist: `deploy/compose/postgres/postgresql.conf`
- PgBouncer reference config: `deploy/compose/pgbouncer/pgbouncer.ini`
- Lab results: `docs/benchmarks/reports/2026-11-im-baseline.md`
- Load-test harness: `test/loadtest/README.md`
