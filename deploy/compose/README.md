# Deployment and sizing guide

This directory contains the Compose topologies and deployment references for
running Nonoka IM beyond a single `docker compose` process. The Go application
is unchanged by these files: they only shape infrastructure, topic creation,
connection budgets and resource limits.

> These compose files are development / lab references, not a production
> orchestrator. A production deployment should translate the same topology into
> Kubernetes, Nomad or your cloud's managed services.

## File layout

| File | Purpose |
| --- | --- |
| `demo.yml` | Minimal single-host demo: one gateway, one msgworker, one agent/bot worker, single-node MongoDB replica set. |
| `scale.yml` | Scale demo: nginx → 2 gateways, N msgworkers, 3-node MongoDB replica set, explicit Kafka topics via `kafka-init`, optional PgBouncer. |
| `cluster.yml` | Self-contained cluster benchmark: Redis Cluster, 3-node MongoDB replica set, 3 msgworkers. See `CLUSTER_BENCH.md`. |
| `test.yml` | Integration-test dependencies: PostgreSQL, OpenFGA, Redis, MongoDB, Meilisearch and KRaft Kafka. |
| `kafka-ha.yml` | Standalone 3-broker KRaft Kafka lab (RF=3, min ISR=2) for broker fault drills; not included by any app topology. See `KAFKA_HA.md`. |
| `base/infra-single.yml` | Include fragment with the single-host infrastructure used by `demo.yml`. |
| `base/infra-scale.yml` | Include fragment with the replica-set infrastructure used by `scale.yml`. |
| `base/app-env.yml` | `extends` fragment for environment values every app process must share (OpenFGA, internal push, worker secrets, pprof). |
| `../../docker-compose.yml` | Thin `include:` wrapper for `demo.yml`; primary entrypoint for `make demo`. |
| `../../docker-compose.scale.yml` | Thin `include:` wrapper for `scale.yml`; primary entrypoint for `make demo-scale`. |
| `../../docker-compose.cluster.yml` | Thin `include:` wrapper for `cluster.yml`; primary entrypoint for `make demo-cluster`. |
| `../../docker-compose.test.yml` | Thin `include:` wrapper for `test.yml`; used by CI and `make test-deps-*`. |
| `kafka/init-topics.sh` | Idempotent topic creation: partitions, replication factor, `min.insync.replicas`. |
| `pgbouncer/pgbouncer.ini` | Reference transaction-pooling config; the `pgbouncer` profile renders equivalent settings from env. |
| `postgres/postgresql.conf` | Tuning checklist for a dedicated 4 vCPU / 16 GB PostgreSQL host. |
| `mongo-sharded.yml` | Dev-only sharded MongoDB: 1 config server + 2 single-node shards + mongos. Not HA. |
| `redis-sentinel.yml` + `redis/sentinel.conf` | Development reference for a Redis master/replica + 3 sentinels topology. |
| `mongo/sharded-init.sh` | Initiates the dev sharded cluster and adds both shards. |
| `.env.example` | Documented, env-overridable compose values. |
| `../observability/alerts.yml` | Prometheus alert rules for the services. |

The root `docker-compose*.yml` files are deliberately thin: they only pin the
Compose project name and `include:` the real topology under this directory.
Existing `docker compose -f docker-compose*.yml ...` commands, the Makefile and
CI keep working unchanged. Paths inside the topology files are relative to
`deploy/compose/` (and fragments to `deploy/compose/base/`).

Each topology has an explicit repo-specific project name, so containers,
networks and volumes never collide with each other or with unrelated Compose
projects on the same developer machine:

| Topology | Compose project | Primary command |
| --- | --- | --- |
| Demo | `nonoka-im-demo` | `make demo` |
| Scale | `nonoka-im-scale` | `make demo-scale` |
| Cluster benchmark | `nonoka-im-cluster` | `make demo-cluster` |
| Test dependencies | `nonoka-im-test` | `make test-deps-up` / `make test-deps-down` |

Because `include:` ignores the included file's `name:`, the project name lives
in both the root wrapper and the topology file (same value) so either entrypoint
is safe. Running a topology file directly (`docker compose -f
deploy/compose/demo.yml ...`) reads `.env` from `deploy/compose/`; use the root
wrapper or the Makefile targets when you want the repository-root `.env`.

## Topologies

### Minimal (`make demo`)

- `deploy/compose/demo.yml` (via the root wrapper), one host, one process per
  role plus a one-shot `migrate` service.
- Single-node MongoDB replica set (compose initialises it; majority writes become
  meaningful only with three members), single Kafka broker, single PostgreSQL
  and Redis.
- Intended for functional development and demos. Do not use it for performance
  conclusions or availability claims.

### Scale (`make demo-scale`)

- nginx on `:18000` load-balances WebSocket and HTTP across `gateway-1` and
  `gateway-2`.
- `MSG_WORKERS` msgworker replicas (default 3) share the `msgworker-group`
  Kafka consumer group.
- MongoDB is a 3-node replica set, but all members run on one host: this
  survives a process failure, not a host failure.
- Kafka is a single broker with explicit topics (RF=1 by default). Consumer
  rebalancing, partition assignment and the subject of this refactor (keyed
  worker pools) can be exercised here, but broker failover cannot.
- Optional PgBouncer profile; see below.

```bash
make demo-scale
MSG_WORKERS=6 make demo-scale
docker compose -f docker-compose.scale.yml ps
docker compose -f docker-compose.scale.yml logs -f msgworker
make demo-down
```

The first `make demo-scale` waits for `kafka-init` to create
`im-messages`, `im-messages-dlq`, `agent-events` and `agent-events-dlq`, then
starts the applications. Creating topics before consumers is deliberate: the
stack disables Kafka broker-side auto-creation.

Compose reads variables from the repository-root `.env`, so merge values from
`deploy/compose/.env.example` into the existing `.env` rather than overwriting
it (it may already hold a local `DEEPSEEK_API_KEY`). Replica counts are Makefile
arguments, not `.env` values:

```bash
MSG_WORKERS=6 AGENT_WORKER_REPLICAS=2 make demo-scale
```

### Cluster benchmark (`make demo-cluster`)

- `deploy/compose/cluster.yml`; Redis Cluster, 3-node MongoDB replica set,
  3 msgworkers and 2 gateways behind nginx on `:18000`.
- Self-contained on purpose: its Redis/durability/resource settings differ from
  the scale topology. See `CLUSTER_BENCH.md` for ports, limits and measured
  results.
- It publishes the same `18000` / `8001` / `8002` ports as scale; run
  `make demo-down` before switching.

### Kafka HA fault lab (`deploy/compose/kafka-ha.yml`)

- A standalone 3-broker KRaft cluster with RF=3 and `min.insync.replicas=2`,
  used by `scripts/fault-kafka.sh`. It is not part of demo, scale or cluster.
- Host listeners are loopback-only on `39092`–`39094`; containers on the lab
  network use `<broker>:19092`.
- See `KAFKA_HA.md` for wiring the IM stack to the lab, running the broker-kill
  drill, checking consumer lag and metrics, and the limits of a single-host
  fault test.

### HA (production reference)

| Layer | Recommendation |
| --- | --- |
| Gateways | 2+ instances in different failure domains, behind an L4/L7 load balancer. WebSocket connections stick after establishment; keep the LB idle timeout above the gateway heartbeat window. |
| msgworkers | 3+ replicas, same consumer group. Consumer parallelism is no longer limited to one handler per partition after the keyed worker-pool change, but partitions still cap Kafka-side parallelism and ordering lanes. |
| Kafka | 3+ brokers across AZs, `default.replication.factor=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`, producer `acks=all` (already the app default). |
| MongoDB | 3-node replica set across AZs with `w=majority`, or a sharded cluster once the shard-key/index work below is done. |
| PostgreSQL | Managed primary + standby (or Patroni), automated failover, PITR backups. Use PgBouncer in front. |
| Redis | Sentinel (recommended) or Cluster via `data.redis.mode`; use a managed endpoint or the example in the Redis section. |
| Agent / bot workers | 2+ replicas each. They use their own Kafka consumer groups, so they scale independently of msgworkers. |
| Secrets | One shared `INTERNAL_PUSH_TOKEN`, `AGENT_WORKER_JWT_SECRET`, `AGENT_SECRET_KEY`, `BOT_SECRET_KEY` and OpenFGA token across all replicas. Rotate via your secret manager, not `.env`. |
| Profiling | `/metrics` and `/debug/pprof/*` are on the probe/HTTP ports. Set `OBSERVABILITY_PPROF_TOKEN` or `OBSERVABILITY_PPROF_DISABLED=1` in shared environments; do not publish the probe port. |

## Sizing guidance

The values below are starting points for a single host or a small cluster of
equally sized nodes. Leave 10–20% CPU and memory headroom for the kernel, page
cache and burst load. Disk IOPS matter more than vCPU for PostgreSQL, MongoDB
and Kafka.

| Component | 8 vCPU (smoke / dev) | 16 vCPU | 32 vCPU |
| --- | --- | --- | --- |
| gateways | 2 × 0.5 CPU / 512 MiB | 2 × 1 / 768 MiB | 4 × 1 / 1 GiB |
| msgworkers | 2 × 1 CPU / 512 MiB | 4 × 1.5 / 1 GiB | 8 × 1.5 / 1 GiB |
| Kafka brokers | 1 × 1 CPU / 2 GiB (RF=1) | 3 × 1 CPU / 2 GiB (RF=3) | 3 × 2 CPU / 4 GiB |
| MongoDB | 3-node RS, 0.5 CPU / 1 GiB each | 3-node RS, 0.5 CPU / 1.5 GiB each | 3-node RS, 1 CPU / 3 GiB each |
| PostgreSQL | 1 CPU / 2 GiB | 2 CPU / 4 GiB | 4 CPU / 12 GiB |
| Redis | 0.25 CPU / 256 MiB | 0.5 CPU / 512 MiB | 1 CPU / 2 GiB |
| nginx | 0.25 CPU / 128 MiB | 0.25 CPU / 256 MiB | 0.5 CPU / 512 MiB |
| agent + bot workers | 1 CPU / 1 GiB total | 0.75 CPU / 1.5 GiB total | 1.5 CPU / 2 GiB total |

These rows are CPU budgets that add up to roughly the host size. Running three
Kafka brokers or three MongoDB members on one 16/32 vCPU host is useful for
failure testing but does not survive host loss; production spreads them across
nodes/AZs and budgets each node separately.

The compose defaults target roughly a 16 vCPU / 32 GB host. On an 8 vCPU
machine reduce gateway/msgworker/mongo limits first, or run Kafka and MongoDB on
a separate host. Do not count Kafka page cache as free memory: it is the point
of the broker.

For message throughput, assume the storage path (MongoDB primary writes +
PostgreSQL conversation updates) saturates before the Go CPU does. Measure with
`make loadtest`, `./bin/loadtest`, gateway/msgworker Prometheus metrics and
MongoDB `serverStatus`.

## Connection budget

Every Go process opens its own SQL pool. `max_open_conns` is the *upper bound
per process*, not a reservation, but a burst across all replicas can still
exhaust `max_connections`.

Current defaults:

| Process | Pool size | Replicas at defaults | Connections |
| --- | --- | --- | --- |
| gateway | 50 (`configs/config.scale.yaml`) | 2 | 100 |
| msgworker | 50 (`configs/config.scale.yaml`) | 3 | 150 |
| agent-worker | 30 (`configs/agent-worker.yaml`) | 1 | 30 |
| bot-worker | 30 (`configs/bot-worker.yaml`) | 1 | 30 |
| **Total** | | | **310** |

PostgreSQL in the scale compose allows `POSTGRES_MAX_CONNECTIONS=500`, leaving
about 190 connections for migrations, admin sessions, `pg_dump`, monitoring and
unexpected bursts. Raising `MSG_WORKERS` adds 50 connections per replica:

```text
2*50 + MSG_WORKERS*50 + agent_replicas*30 + bot_replicas*30 <= max_connections * 0.7
```

`make db-budget` (or `./scripts/db-budget.sh`) applies the formula to
`configs/config.scale.yaml`, `configs/config.docker.yaml`,
`configs/agent-worker.yaml` and `configs/bot-worker.yaml`. It prints per-process
connections, the total, the 70% safety line, the PgBouncer server-pool math and
exits non-zero when the total is over budget:

```bash
make db-budget
./scripts/db-budget.sh --msgworker 8 --agent-worker 2 --bot-worker 2
./scripts/db-budget.sh --profile docker --gateway 2 --msgworker 3
```

The script defaults to the scale profile (2 gateways, 3 msgworkers, 1 agent
worker and 1 bot worker). It reads `POSTGRES_MAX_CONNECTIONS` (default `500`)
and accepts `--gateway`, `--msgworker`, `--agent-worker`, `--bot-worker`,
`--postgres-max-connections` and the `PGBOUNCER_*` flags shown by
`./scripts/db-budget.sh --help`. The budget is the 70% safety line, so a
deployment that fits `max_connections` but exceeds 70% still needs attention.

At 4 msgworkers the total crosses the ~70% safety line (360 vs 350); at 7
msgworkers even the hard 500-connection limit is exceeded. Either lower
`max_open_conns`, raise `max_connections` (and the host memory), or put
PgBouncer in front.

Rules of thumb:

- Keep total process pools below ~70% of `max_connections`; PostgreSQL needs
  superuser reserved slots and maintenance headroom.
- `max_idle_conns` should be much smaller than `max_open_conns`; idle
  connections still consume backend memory.
- `conn_max_lifetime` must be shorter than the database failover/credential
  rotation window so stale connections drain.
- Do not route schema migrations through a transaction-mode pooler. The
  migration runner takes a session-level `pg_advisory_lock`, which transaction
  pooling cannot pin to one backend. Every compose topology starts a one-shot
  `migrate` service that connects directly to PostgreSQL and exits; all app
  replicas run with `DB_MIGRATE=off`. This also prevents concurrent goose /
  `CREATE INDEX CONCURRENTLY` races during a cold start or rolling deploy.

The optional `internal/metrics/dbpool` collector exposes
`nonoka_db_pool_max_open_connections`, `open_connections`, `in_use_connections`,
`idle_connections`, `wait_count_total` and `wait_duration_seconds_total` from
`sql.DBStats`. It is nil-safe and not registered by default; a composition root
wires it with `dbpool.RegisterPoolMetrics(reg, sqlDB, "gateway")`. Alert when
`in_use_connections` stays at the max or `wait_count_total` grows: the process
pool is then the bottleneck, before PostgreSQL itself.

### Optional PgBouncer

The `pgbouncer` profile is opt-in and uses transaction pooling with
`max_prepared_statements=200` for pgx/GORM. PgBouncer multiplexes many client
connections onto a small server pool. Its settings are exposed as
`PGBOUNCER_*` variables in `.env`; `pgbouncer.ini` documents the equivalent
standalone configuration. Formulas, pool math and 8/16 replica examples are in
`docs/pgbouncer-sizing.md`.

1. Apply migrations once with the default direct configuration:
   `make demo-scale` runs the one-shot `migrate` service before the gateways
   and workers. The app replicas already run with `DB_MIGRATE=off`.
2. Point the gateway/msgworker config at the pooler by editing
   `configs/config.scale.yaml`:
   ```yaml
   data:
     database:
       source: host=pgbouncer user=nonoka password=nonoka dbname=nonoka port=6432 sslmode=disable
       max_open_conns: 100
       max_idle_conns: 10
   ```
   Both processes read this file. Keep the sum of all process pools at or
   below `PGBOUNCER_MAX_CLIENT_CONN` for each pooler instance.
3. Point agent/bot workers at it without editing compose:
   ```bash
   WORKER_POSTGRES_DSN='host=pgbouncer user=nonoka password=nonoka dbname=nonoka port=6432 sslmode=disable' \
     docker compose -f docker-compose.scale.yml --profile pgbouncer up -d --build \
       --scale msgworker=3
   ```
4. Verify with the admin console:
   ```bash
   docker compose -f docker-compose.scale.yml exec pgbouncer \
     psql -h 127.0.0.1 -p 6432 -U nonoka pgbouncer -c 'SHOW POOLS;'
   ```

The profile keeps `PGBOUNCER_DEFAULT_POOL_SIZE=25`,
`PGBOUNCER_RESERVE_POOL_SIZE=10` and `PGBOUNCER_MAX_DB_CONNECTIONS=100`.
PgBouncer limits apply per pooler instance:

```text
per_pair_ceiling = min(default_pool_size + reserve_pool_size,
                       max_db_connections,
                       max_user_connections)
pooler_servers   = pgbouncer_instances * per_pair_ceiling
total_servers    = pooler_servers + direct migrations/admin/monitoring
```

`default_pool_size` is the server pool for each `(database, user)` pair, not a
global number; with one `nonoka` database and one `nonoka` user there is one
pair per instance. `reserve_pool_size` raises that pool only after
`reserve_pool_timeout`; `max_db_connections` caps one database across users and
`max_user_connections` caps one user across databases. `max_client_conn` limits
client sockets, not PostgreSQL server connections. A PgBouncer value of `0`
disables the corresponding cap.

With the compose defaults the burst ceiling is 35 server connections per pair
(25 + 10), below the 100 hard cap. One pooler therefore uses 35 real PostgreSQL
connections under burst, two poolers use 70. Application pools can stay much
larger because PgBouncer multiplexes clients onto the server pool; keep the sum
of app pools below `pgbouncer_instances * max_client_conn` (1000 per pooler by
default). `make db-budget` prints this math together with the direct-pool
budget, for example:

```bash
PGBOUNCER_INSTANCES=2 make db-budget ARGS="--msgworker 16 --agent-worker 2 --bot-worker 2"
```

Do not route migrations through the pooler: the one-shot `migrate` service
connects directly and counts against the 30% headroom, not against
`PGBOUNCER_MAX_DB_CONNECTIONS`.

If a driver reports duplicate/prepared-statement errors, keep
`max_prepared_statements` enabled on PgBouncer >= 1.21. If the driver still
cannot use named prepared statements through transaction pooling, set pgx
`default_query_exec_mode=exec` in the DSN (unnamed statements, no server-side
prepared-statement cache). Session pooling is the last resort, at the cost of
connection reuse.

## Kafka

`kafka-init` is the source of truth for topics in the scale stack:

| Variable | Default | Meaning |
| --- | --- | --- |
| `KAFKA_TOPICS` | the six IM/agent topics | Space-separated topics to create. |
| `KAFKA_IM_PARTITIONS` | `KAFKA_NUM_PARTITIONS`, then `12` | Partitions for IM topics (`im-messages*`). Existing topics are only grown, never shrunk. Keep in sync with `data.kafka.partitions`. |
| `KAFKA_AGENT_EVENT_PARTITIONS` | `64` | Partitions for `agent-events` and every topic whose name starts with `agent-events`; its DLQ and parked topic therefore follow the source. |
| `KAFKA_NUM_PARTITIONS` | `12` | Legacy fallback for `KAFKA_IM_PARTITIONS`. Set `KAFKA_IM_PARTITIONS` explicitly on new deployments. |
| `KAFKA_REPLICATION_FACTOR` | `1` | Use `3` on a 3-broker HA cluster. |
| `KAFKA_MIN_INSYNC_REPLICAS` | auto (`2` for RF>=2, else `1`) | `2` with RF=3 is the durability baseline. |

The script creates missing topics, grows an existing topic to the requested
partition count, and applies `min.insync.replicas`; it never shrinks a topic.
It warns when an existing topic's replication factor is lower than requested.
Changing RF requires a partition reassignment; broker/topic auto-creation is
disabled so a typo cannot silently create a 1-partition production topic.

Partition guidance:

- IM topics start at 12. 12–24 partitions covers roughly 1k–3k msg/s with one
  consumer group and headroom for rebalances; add partitions only when measured
  consumer lag grows despite CPU headroom.
- `agent-events` starts at 64. It is an agent control plane consumed by both
  `agent-worker` and `bot-worker` with different consumer groups, and its burst
  shape (run scheduling, streaming, deliveries) is spikier than chat traffic.
  Use 128 only when measured event lag or agent-run throughput justifies it.
- DLQ and parked topics follow their source: 12 for `im-messages*`, 64 for
  `agent-events*`. Republishing a batch then preserves the original key
  distribution.
- More partitions increase metadata, leader-election and rebalance cost. Do not
  jump to 100 "for scale".
- After the keyed worker-pool change, a msgworker can process keys concurrently
  within a partition while preserving per-topic ordering, so partitions are no
  longer the only concurrency knob. `msgworker.consumer_workers` (16 in
  `configs/config.scale.yaml`) and `msgworker.consumer_inflight_per_worker` (256) control
  that pool and its backpressure; `conversation_workers` and
  `conversation_queue_size` bound the PostgreSQL conversation coalescer. Raising
  them without CPU and MongoDB headroom only moves queueing elsewhere. Size the
  worker pool and the partition count together; neither substitutes for fixing
  a slow MongoDB write path.
- HA: three brokers, RF=3, `min.insync.replicas=2`, `acks=all`. In the scale
  stack set `KAFKA_REPLICATION_FACTOR=3` and
  `KAFKA_MIN_INSYNC_REPLICAS=2` only when three brokers actually exist.
- `agent-events` is consumed by both `agent-worker` and `bot-worker` with
  different consumer groups (fan-out), while msgworker replicas share one group
  (work sharing). Do not accidentally put them in the same group.

## MongoDB

### Replica set (recommended first step)

Use a 3-node replica set in three failure domains. The app writes with
`write_concern: majority` (see `configs/config.scale.yaml`), which protects
against primary failover at the cost of one extra acknowledgement. Keep reads
on the primary until a read-preference setting exists in the config schema.

Operational notes:

- The application creates its indexes at startup. Do not drop them during a
  rolling restart; index creation is idempotent.
- `messages_topic_time` and `inbox_topic_time` are only used by the MongoDB
  search backend (`search.enabled=true`, `search.backend=mongo`), so they are
  created only when that backend is active. Switching to Meilisearch or
  disabling search does not drop them automatically. To reclaim the write
  throughput, drop them manually once the Mongo backend is no longer in use:
  `db.messages.dropIndex("messages_topic_time")` and
  `db.inboxes.dropIndex("inbox_topic_time")`. Re-enabling the Mongo backend
  recreates them at startup; without them Mongo search falls back to a
  collection scan.
- Back up with `mongodump`/snapshots consistent across the replica set.
- Watch WiredTiger cache versus container memory. The scale compose sets
  `MONGO_WIREDTIGER_CACHE_GB=0.5` per node; raising it above ~50% of the
  container limit invites OOM kills.

### Sharded cluster

Shard only when a replica set cannot absorb writes or the data set no longer
fits a practical maintenance window (roughly multi-TB). Sharding is a schema
decision: the shard key is fixed at `shardCollection` time (resharding is
expensive), and every unique index must include the shard key.

Recommended shard keys:

| Collection | Shard key | Why |
| --- | --- | --- |
| `messages` | `{topic: "hashed"}` | All messages for a topic stay together; topic equality reads target one chunk; writes spread across shards. |
| `inboxes` | `{user_id: "hashed"}` | Per-user inbox reads/writes are the dominant access path. |
| `topic_seqs` | `{topic: "hashed"}` | One counter document per topic; hashing spreads the hot counters. |
| `mention_inboxes` | `{user_id: "hashed"}` | Same access pattern as inboxes. |

**Unique-index constraint:** MongoDB requires every unique index on a sharded
collection to include the shard key. The application creates the messages
dedup index as `(topic, sender_id, client_msg_id)` and drops the legacy
`(sender_id, client_msg_id)` index at startup. The other unique indexes already
include their proposed shard key (`inboxes`/`mention_inboxes` include
`user_id`; `topic_seqs` includes `topic`). The dev sharded template shards
these collections; verify `EnsureIndexes` succeeds in your environment before
enabling it for production data.

`delivery_status` is not part of the current schema: P2P delivery receipts
update `inboxes`/`mention_inboxes` in place and group ACKs are handled by the
gateway without per-recipient rows.

Example production commands (run after the application has created its indexes
and before writing production data):

```javascript
sh.enableSharding("nonoka_im")
sh.shardCollection("nonoka_im.messages", {topic: "hashed"})
sh.shardCollection("nonoka_im.inboxes", {user_id: "hashed"})
sh.shardCollection("nonoka_im.topic_seqs", {topic: "hashed"})
sh.shardCollection("nonoka_im.mention_inboxes", {user_id: "hashed"})
```

Production topology: 3 config servers (replica set), 2+ shards with 3 members
each across AZs, 2+ mongos routers behind the application's connection string.
The dev template in this directory is intentionally much smaller:

```bash
docker compose -f deploy/compose/mongo-sharded.yml up -d
# mongos is published on 127.0.0.1:${MONGO_SHARDED_PORT:-27019}
# (27018 is left free for deploy/compose/test.yml)
mongosh "mongodb://127.0.0.1:27019/?directConnection=true"
docker compose -f deploy/compose/mongo-sharded.yml down -v
```

It runs one config server and two single-node shards on one host. Every
replica set has one member, so any container loss takes the cluster down. The
init script adds the shards and shards the four collections above; run it only
against a fresh database, because the shard key is fixed at `shardCollection`
time. Treat it as a local mongos/shard-key sandbox, not an HA or benchmark
topology.

## Redis

Redis stores refresh tokens, sessions/routing, sequence floors and agent run
streams. `data.redis.mode` selects `single`, `sentinel` or `cluster`:

```yaml
data:
  redis:
    mode: sentinel
    master_name: nonoka
    addrs: ["10.0.1.11:26379", "10.0.1.12:26379", "10.0.1.13:26379"]
    password: ${REDIS_PASSWORD}
    db: 0
    read_timeout: 0.2s
    write_timeout: 0.2s
```

`mode: cluster` uses `addrs` as seed nodes. Multi-key Lua scripts in the
gateway already use Redis hash tags for the user session/device keys, so the
session scripts stay in one slot.

Operational notes:

- Sentinel is the recommended self-hosted HA topology. A development reference
  topology is in `redis-sentinel.yml`; start it with
  `docker compose -f deploy/compose/redis-sentinel.yml up -d`. Cluster is
  supported for environments that already run it; validate Pub/Sub behavior
  (session-change invalidation) before relying on it, because Redis Cluster
  Pub/Sub is not sharded in every client version.
- Use `noeviction` (or a policy that never evicts sequence/routing keys) and
  alert on memory; evicting sequence state can cause duplicate/lost routing
  metadata. Redis is not the durable message store — MongoDB is.
- Enable AOF (`appendonly yes`, `appendfsync everysec`) for faster restart and
  failover, and monitor `used_memory`, `evicted_keys`, `connected_clients` and
  replication lag.

## Validation and operations

### Logging

All four long-running app processes (gateway, msgworker, agent-worker,
bot-worker) read `LOG_LEVEL` (`debug`, `info`, `warn`, `error`); unset or invalid
values fall back to `info`. `deploy/compose/.env.example` documents the default.
Keep `info` for normal runs: `debug` logs per-message/per-RPC work and is
expensive at fan-out (especially on gateways and msgworkers), so enable it only
for short local troubleshooting and revert afterwards.

Validate compose files without starting containers:

```bash
make compose-config   # all four root wrappers + standalone topologies
docker compose -f docker-compose.scale.yml config --quiet
docker compose -f docker-compose.scale.yml --profile pgbouncer config --quiet
docker compose -f deploy/compose/mongo-sharded.yml config --quiet
```

The root wrappers validate the same model that `make demo*` runs. The
standalone commands are useful when editing a topology before wiring it into a
wrapper:

```bash
docker compose -f deploy/compose/demo.yml config --quiet
docker compose -f deploy/compose/scale.yml config --quiet
docker compose -f deploy/compose/cluster.yml config --quiet
docker compose -f deploy/compose/test.yml config --quiet
```

Demo, scale and test now use repo-specific names instead of the original
directory-derived `nonoka-im` project; the cluster project keeps its existing
`nonoka-im-cluster` name. If containers from an older checkout are still
present, remove them once before starting the new stack; otherwise the fixed
`container_name` values conflict:

```bash
docker compose -p nonoka-im -f docker-compose.scale.yml down -v
docker compose -p nonoka-im -f docker-compose.yml down -v
docker compose -p nonoka-im -f docker-compose.test.yml down -v  # test deps only
```

Before a load test or release:

- `docker compose ... ps` shows every dependency healthy and `kafka-init`
  exited 0. The one-shot `openfga-ready` (or `openfga-ready-test`) barrier must
  also exit 0; OpenFGA's distroless image has no shell/wget, so that barrier is
  the readiness probe for `/healthz`.
- `docker compose ... logs kafka-init` lists all four topics.
- msgworker `/healthz` and `/readyz` are green on every replica, and consumer
  lag is stable.
- PostgreSQL `pg_stat_activity` stays below the budget above; PgBouncer
  `SHOW POOLS` has no long `query_wait_time` queue.
- MongoDB `db.serverStatus().connections` and replica lag are healthy.

`make demo-down` removes the demo, scale and cluster stacks, including volumes.
Use it before switching between `make demo`, `make demo-scale` and
`make demo-cluster`, because they publish overlapping host ports.
