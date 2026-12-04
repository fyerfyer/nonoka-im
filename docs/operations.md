# Operations

This is the current operational guide for Nonoka IM: deployment topologies,
health checks, shared secrets, backups and known limits. Historical refactor
and review notes live in [`docs/history/`](history/README.md).

## Topologies

The root `docker-compose*.yml` files are thin `include:` wrappers; the real
definitions live in `deploy/compose/`. Every topology uses a repo-specific
Compose project name so volumes and containers do not collide.

| Command | Topology | Public endpoints | Config |
| --- | --- | --- | --- |
| `make demo` | 1 gateway, 1 msgworker, 1 agent-worker, 1 bot-worker, 1 MongoDB, 1 Kafka, web | HTTP `:8000`, WS `/ws`, web `:3001` | `configs/config.docker.yaml` |
| `make demo-scale` | nginx → 2 gateways, N msgworkers, optional agent replicas, 3-node Mongo RS | nginx `:18000`, gateways `:8001`/`:8002`, web `:3001` | `configs/config.scale.yaml`, `configs/agent-worker.yaml`, `configs/bot-worker.yaml` |
| `make demo-perf` | Lean 2-gateway/msgworker stack for perf gates; no web/agent/bot/search/Jaeger | nginx `:18000`, gateways `:8001`/`:8002` | `configs/config.perf.yaml` |
| `make demo-cluster` | Redis Cluster benchmark topology | nginx `:18000`, gateways `:8001`/`:8002` | `configs/config.cluster.yaml` |

```bash
make demo
docker compose -f docker-compose.yml ps
docker compose -f docker-compose.yml logs -f nonoka-im msgworker agent-worker bot-worker

MSG_WORKERS=6 AGENT_WORKER_REPLICAS=2 make demo-scale
make demo-down   # stops demo, scale and cluster projects, including volumes
```

`make demo` and `make demo-scale` build images from the repository `Dockerfile`.
`make compose-config` validates every wrapper and standalone topology without
starting containers. The Compose files are development/lab references; the
repository does not currently ship Helm or Kubernetes manifests.

## Startup order and migrations

- Every stack starts a one-shot `migrate` service (`cmd/nonoka-migrate`) before
  the gateway and workers. Application containers run with `DB_MIGRATE=off`;
  do not run migrations through PgBouncer because the runner needs a
  session-level advisory lock.
- `kafka-init` creates the IM and agent topics in the scale/cluster stacks.
  The demo broker allows auto-creation, and `msgworker`/`agent-worker` enforce
  expected topic names and partition counts at startup (`KAFKA_ENSURE_TOPICS`,
  `KAFKA_STRICT_PARTITIONS`).
- OpenFGA auto-bootstrap is for development only. Production deployments should
  set `OPENFGA_STORE_ID`/`OPENFGA_MODEL_ID` and disable
  `OPENFGA_AUTO_BOOTSTRAP`.
- Use `make migrate` only for local databases; in Compose the migration service
  is the supported path.

## Health and observability

| Process | Endpoints |
| --- | --- |
| `nonoka-im` gateway | HTTP `:8000` (`/healthz`, `/readyz`, `/metrics`), gRPC `:9002`, WebSocket `/ws`. `/readyz` checks the Redis routing dependency; Compose healthcheck uses `/healthz`. |
| `msgworker` | Probe port `9001` in scale/perf, `18001` by default: `/healthz`, `/readyz`, `/metrics`. Readiness checks Kafka, PostgreSQL and MongoDB. |
| `agent-worker` | Health `:8090` (`/healthz`, `/readyz`), metrics `:8091`. |
| `bot-worker` | Health `:8092` (`/healthz`, `/readyz`), metrics `:8093`. |
| OpenFGA | `:8080`, including `/healthz`. |
| Jaeger (demo) | UI `http://127.0.0.1:16686`; OTLP HTTP `:4318`. |

```bash
docker compose -f docker-compose.yml ps
docker compose -f docker-compose.yml logs --tail=200 msgworker
curl -fsS http://127.0.0.1:8000/healthz >/dev/null
docker compose -f docker-compose.yml exec msgworker wget -qO- http://127.0.0.1:18001/readyz
```

Prometheus alert rules are in `deploy/observability/alerts.yml`; the shipped
rules cover the Agent outbox and search-index backlog only. DLQ depth, queue
age, consumer lag, provider failures and PostgreSQL/Redis pool health are
exported as metrics but are not bundled as alert rules; wire them into your
own alerting stack. `/debug/pprof/*` is served by the gateway HTTP server and
should be protected with `OBSERVABILITY_PPROF_TOKEN` or disabled with
`OBSERVABILITY_PPROF_DISABLED=1` outside local development. `/metrics` can be
protected independently with `OBSERVABILITY_METRICS_TOKEN`; Prometheus must
send it as a Bearer token or `X-Observability-Token` header. The gateway
`/healthz` and `/readyz` endpoints are intentionally cheap and do not require
the metrics token.

OpenFGA ships a distroless static image with no shell or HTTP client. The
Compose topologies therefore add a one-shot `openfga-ready` (or
`openfga-ready-test` in the test stack) Alpine barrier that polls `/healthz`
before application services start; `make test-deps-up` uses
`docker compose up --wait` against the same readiness signal.

## Configuration and secrets

Configuration precedence for the workers is built-in defaults < YAML file <
environment variables. Secrets stay in the environment (or a secret manager),
never in `configs/*.yaml`.

Shared values that every replica must agree on:

- `INTERNAL_PUSH_TOKEN` — gateway internal PushService authentication.
- `AGENT_WORKER_JWT_SECRET`, `AGENT_SECRET_KEY`, `BOT_SECRET_KEY` — worker
  signing/sealing material.
- `OPENFGA_API_URL` and, outside local bootstrap, `OPENFGA_STORE_ID`,
  `OPENFGA_MODEL_ID`, `OPENFGA_API_TOKEN`.
- One provider key per `model_catalog.key_ref` (for example
  `DEEPSEEK_API_KEY`); the same secret must reach `agent-worker` and the
  gateway admin UI.
- `AGENT_ADMIN_USER_IDS` — comma-separated platform administrators, written
  idempotently to OpenFGA on gateway startup.
- `NONOKA_ENV=production` makes the gateway fail closed when `auth.jwt_secret`
  is still one of the published demo values; set a random 32+ byte secret in
  YAML or via `${ENV}` interpolation first. It also rejects published demo
  values for `INTERNAL_PUSH_TOKEN`, `AGENT_WORKER_JWT_SECRET` and
  `AGENT_SECRET_KEY` when present, and requires non-empty WebSocket origins
  plus protected/disabled pprof. The same profile makes `agent-worker`,
  `bot-worker` and `msgworker` reject the published demo or weak values for
  their shared secrets; local/demo mode only logs a warning and keeps the
  intentional Compose defaults working.

Redis supports `single`, `sentinel` and `cluster` through `data.redis.mode`.
Use `noeviction`-style policies for session/sequence keys; MongoDB is the
durable message store, Redis is not. PostgreSQL connection budgeting and
PgBouncer sizing are documented in [`docs/pgbouncer-sizing.md`](pgbouncer-sizing.md).

## Data, backup and retention

- PostgreSQL is authoritative for users, conversations, Agent runs, approvals,
  usage, audit and bot deliveries. Back it up with PITR.
- MongoDB is authoritative for message bodies, inboxes, mentions and topic
  sequence floors. Use a consistent replica-set snapshot or `mongodump`.
  msgworker backfills `topic_seqs.max_seq` from persisted messages on startup
  before consuming; this is required when upgrading from builds whose coarse
  Redis-fallback backup only advanced at seq 1 and every 100 messages.
  Stop all old msgworker replicas before starting upgraded ones: an old worker
  allocates from `im:seq:<topic>` while a new worker allocates from
  `topic_seqs`, and the two allocators can otherwise hand out the same seq.
  The startup backfill has a 5 minute bound and fails startup if it cannot
  finish; run it during a maintenance window or pre-seed the floors offline.
- Redis holds refresh tokens, sessions/routing, sequence ranges and Agent run
  streams; losing it requires clients to re-authenticate but does not lose
  persisted messages.
- Agent retention defaults: terminal runs 180 days, usage 365 days; turns are
  opt-in. Audit retention defaults to 365 days. See
  [`docs/agent-retention.md`](agent-retention.md).
- To rebuild an optional Meilisearch index from MongoDB:
  `make search-reindex` (`cmd/search-index`). Search failures are isolated from
  the message write path.
- IM history retention is opt-in and disabled by default. The batch job deletes
  old `messages`, `inboxes` and `mention_inboxes` rows while keeping
  `topic_seqs` and conversation summaries; with Meilisearch it enqueues durable
  index-delete tasks for the relay. Preview and run it with:

  ```bash
  RETENTION_DAYS=180 RETENTION_DRY_RUN=1 make im-retention
  RETENTION_DAYS=180 make im-retention
  ```

  `cmd/im-retention` creates the `created_at` retention indexes on the first
  non-dry-run pass and is bounded by `RETENTION_ARGS` such as
  `-batch 5000 -max-batches 1000`. Dry-run performs no writes (and may scan
  until those indexes exist). It does not delete `im_files` attachment rows;
  attachment bytes are stored inline in the `im_files` MongoDB collection (no
  object-storage bucket or lifecycle policy is involved).

## Benchmarks and load

Use the lean stack for repeatable measurements:

```bash
make demo-perf
make loadtest                 # builds bin/loadtest
./scripts/loadtest-baseline.sh
./scripts/perf-gates.sh       # 1000-member group fan-out/ACK gates
```

Agent end-to-end tests use `cmd/agent-load` and
`scripts/agent-replica-matrix.sh`; see [`docs/agent-loadtest.md`](agent-loadtest.md).
Methodology, durability profiles and the report index are in
[`docs/benchmarks.md`](benchmarks.md). Do not compare results from different
hosts, replication factors or write concerns.

## Known limits

- All Compose topologies run on one host. Multi-node Kafka/MongoDB members in
  the same host survive process failure, not host failure.
- The demo uses Kafka RF=1 and a single broker; production needs 3+ brokers,
  RF=3 and `min.insync.replicas=2`.
- `mongo-sharded.yml` is a single-node-per-shard sandbox, not an HA or
  benchmark topology.
- Message recall is currently authorized by sender + `topic_seq`; offline
  clients see the recalled state on history pull.
- Agent runs require a reachable OpenAI-compatible provider and a curated model
  row. Without a provider key, IM works but Agent runs fail.
- Search is optional; when disabled, search APIs return `SEARCH_UNAVAILABLE`.
- IM history retention is opt-in (`make im-retention`); there is no automatic
  TTL. Deleting MongoDB rows does not shrink a Meilisearch index synchronously;
  the command enqueues durable delete tasks for the index relay.
- WebSocket message rate limits are per connection. The gateway also enforces
  `gateway.max_connections` (per gateway), `gateway.max_devices_per_user`
  (account-level across gateways, Redis-backed), `gateway.auth_timeout`
  (unauthenticated sockets), and `gateway.ack_rate_limit` for ACK/read-receipt/
  pull traffic. A user with many devices still adds up message budget across
  connections; account-level message quotas and ingress policy remain the
  responsibility of the identity/ingress layer.
- File and media upload/download, bot runtime routes and `/v1/admin/gateways`
  are hand-written handlers and are not present in the generated
  `openapi.yaml`; use [`docs/api-contract.md`](api-contract.md) as the route
  inventory.
- External bot webhook and MCP private-network access are deny-by-default and
  must be enabled explicitly for local development.
