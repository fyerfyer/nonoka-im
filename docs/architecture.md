# nonoka-im Architecture

> Status: current. This document describes the enforced package boundaries,
> application types and lifecycle conventions. The code and architecture tests
> are authoritative when this document drifts.

Module path: `github.com/fyerfyer/nonoka-im`.

## 1. Bounded contexts

| Context | Packages | Responsibility |
| --- | --- | --- |
| IM | `internal/im/{domain,app,storage/mongo,consumer,push,seq,group,search}` | message persistence, sequencing, delivery, receipts, conversations, groups, search indexing, agent trigger outbox |
| LLM | `internal/llm`, `internal/data/platform` | Direct OpenAI-compatible model catalog, provider key_ref resolution, runtime endpoint resolution |
| Agent | `internal/agent/{domain,port,app,app/admin,adapters,bootstrap,context,credential,eino,executor,fakeruntime,maintenance,mcp,metrics,ratelimit,runtimecache,skills,skillspec,store,sweeper,tools,worker}` | agent configuration, run state machine, Eino runtime, capability presets/tool policies, approvals, MCP/Skill adapters |
| Platform | `internal/data/{platform,bot}`, `internal/httpapi`, `internal/biz` | model/MCP/skill/bot registries, admin contracts; idempotency port in `biz` with HTTP middleware in `httpapi` |
| Gateway | `internal/gateway`, `internal/gatewayregistry`, `internal/server`, `internal/service` | HTTP/gRPC/WebSocket transport adapters only |
| Shared adapters | `internal/kafka`, `internal/realtime`, `internal/messaging`, `internal/authz`, `internal/metrics`, `internal/httpx`, `internal/alert`, `internal/logging`, `internal/topic` | Kafka, realtime push, IM integration ports, OpenFGA, metrics, HTTP clients, alerts, topic naming |

## 2. Application types

| Binary | Kratos type | Transport | Registry |
| --- | --- | --- | --- |
| `cmd/nonoka-im` | `interface` / `service` | HTTP + gRPC + WebSocket | yes |
| `cmd/msgworker` | `job` | Kafka consumer + probe server | no |
| `cmd/agent-worker` | `job` | Kafka consumer + run pool + probe servers | no |
| `cmd/bot-worker` | `job` | Kafka consumer + Webhook delivery + probe servers | no |
| `cmd/nonoka-migrate` / `authz-migrate` / `search-index` / `im-retention` | `task` | in-process one-shot | no |
| `cmd/agent-bench` / `agent-load` / `mongo-bench` | developer tool | CLI benchmark/load generator | no |

The job binaries are started with `kratos.New` and implement
`transport.Server`:

- `internal/im/consumer.Worker` — Kafka consumer, delivery pool, outbox relay.
- `internal/agent/worker.Worker` — Kafka consumer, queued-run replay, executor
  pool, sweeper.
- `internal/bot/worker.Worker` — Kafka consumer and Webhook delivery loop.
- `internal/server.ProbeServer` — `/healthz`, `/readyz`, `/metrics`.

Kafka consumer groups provide partition assignment and load balancing. Job
applications do not register with a service registry.

## 3. Dependency direction

```text
cmd/*                  composition only
  -> internal/service  DTO <-> app usecases
  -> internal/gateway  WebSocket protocol/session/dispatch
  -> internal/im/app   IM usecases + ports
  -> internal/agent/app Agent usecases + ports
  -> internal/agent/app/admin  agent management usecases
  -> internal/llm      direct provider catalog + endpoint resolution
  -> internal/*/domain pure entities

adapters:
  internal/im/storage/mongo -> internal/im/domain + app ports
  internal/im/consumer      -> internal/im/app + internal/kafka
  internal/im/push          -> internal/im/app + internal/realtime
  internal/data/*           -> domain/ports
  internal/agent/eino       -> internal/agent/port + tools
  internal/messaging/*      -> contracts + adapters
```

Forbidden dependencies are enforced by the declarative matrix in
`test/architecture/architecture_test.go`. Rules are transitive unless marked
direct; violations name the rule and the offending import path.

- `service` -> `data/*`, `im/{storage,consumer,push}`, `gateway`, agent runtime
  adapters (`agent/eino`, `agent/mcp`, `agent/tools/builtin`), bot
  delivery/stream adapters. Generated `api/*` protos are the service DTO layer
  and are allowed.
- `agent/app` (including `app/admin`) -> `agent/eino`, `data/*`, `im/storage`,
  agent adapters (`agent/adapters`, `bootstrap`, `executor`, `worker`, `store`,
  `runtimecache`), `agent/tools/builtin`, `agent/mcp`, `service`, `gateway`,
  `httpapi`; generated API is forbidden as a direct import. The shared
  `internal/realtime` RunEvent contract is allowed.
- `im/app` -> `im/{storage,consumer,push}`, `data/*`, `authz`, `service`,
  `gateway`, `httpapi`
- `gateway` -> `data/*`, `im/storage`, `service`
- `data/*` -> `httpapi`, `service`, `gateway`, generated `api/*`
- `agent/domain`, `im/domain`, `bot/domain` -> gorm, MongoDB driver, Eino,
  `net/http`, generated API, `data`, `service`, `gateway`, agent app/eino,
  `im/storage`, `realtime`
- `agent/port` -> gorm, MongoDB driver, Eino, `net/http`, generated API,
  `data`, `agent/eino`, `service`
- `realtime` shared contract -> `data/*`, `im/storage`, `service`, `gateway`
- `internal/messaging` root -> storage/data adapters
- `bot/app` -> data, bot adapters/delivery/stream, service, gorm, MongoDB driver
- `internal/llm` -> `agent/eino`, `data`, `service`
- `agent/skillspec` -> `agent/eino`, `data`, gorm, MongoDB driver, `net/http`
- `agent/bootstrap` -> `data`; `data/agent` -> `data/im`

## 3.1 Topic authorization

P2P and system topics have deterministic ACLs encoded in the topic name:

- `p2p_<uid1>_<uid2>`: either participant may read/write.
- `sys_<uid>`: only that user may read/write.

`internal/topic.AuthorizeDirect` is the shared rule; `internal/authz` applies it
before consulting OpenFGA. Group topics still use OpenFGA as the single source
of truth for membership. Positive OpenFGA checks are cached briefly; writes
through the application clear the cache. This keeps OpenFGA out of the P2P hot
path without creating a second group ACL.

## 4. IM message flow

```text
WS/HTTP -> im/app.MessageService.Send -> Kafka im-messages
Kafka -> im/consumer.Worker -> im/app.MessageService.HandleIncoming
                              -> im/storage/mongo (message + agent outbox)
                              -> conversations (PostgreSQL)
                              -> im/app.PushService -> gateway gRPC
                              -> im/app.OutboxService -> Kafka agent-events
```

- Mongo collection names and document shapes are unchanged from the previous
  `internal/im/storage/mongo` implementation.
- `domain.Message` is the boundary type; protobuf mapping happens in
  `internal/im/consumer`, BSON mapping in `internal/im/storage/mongo`.
- `messaging.MessageEvent` is the cross-service agent trigger contract.
- `im/app` owns sequencing decisions, bot-trigger policy and conversation
  fan-out; storage adapters only persist.
- Kafka producer keys use `Murmur2Balancer`. FNV hashing of `p2p_*` keys
  clustered most traffic onto a few partitions; Murmur2 distributes evenly
  across the configured 12 partitions in demo/scale.
- `im-messages` is keyed by topic for per-conversation persistence order.
  `agent-events` is also keyed by topic (not event id): session ordering must
  hold at dispatch time, even before all earlier runs exist in PostgreSQL.
  A hot conversation therefore hashes to one dispatch lane; runs still execute
  on independent worker pools.
- The Kafka consumer uses `FetchMessage` plus an explicit commit only after
  the handler succeeds or the message is safely in the DLQ. A failed commit
  keeps the offsets pending; later batches must never implicitly skip them.
- Topic sequence allocation uses a durable MongoDB per-topic allocator. A
  single atomic pipeline update reserves the next sequence or batch; production
  does not reuse a process-local range across Kafka rebalances, so a low cached
  range cannot invert `topic_seq`. Redis `INCR` remains a fallback for tests and
  small embedders only. On startup msgworker raises every `topic_seqs.max_seq`
  to the highest persisted seq in `messages`, `inboxes` and `mention_inboxes`
  before consuming, because the old backup only advanced at seq 1 and every
  100 messages.
- A terminal Agent run event is claimed in PostgreSQL
  (`agent_runs.terminal_event_at`) before it is published and marked successful
  in `agent_runs.terminal_event_published_at` after the broadcaster accepts
  it. Gateway admin cancel/skip and the agent-worker finalizer/sweeper are
  separate processes with separate broadcasters, so an in-memory stream flag
  cannot deduplicate the shared Redis replay sequence. agent-worker
  reconciles recent terminal rows without the success marker after the
  one-minute claim lease expires.
- Gateway receipt/read/recall packets use the Redis peer bus (`im:gateway:fanout`)
  so a user connected to another gateway still receives them. Push worker
  queues are sharded by topic to preserve per-conversation order.
- Same-topic group messages can be drained into one internal
  `PushService/BatchPushMessages` RPC. The gateway applies the message slice to
  each recipient in order, so per-user `topic_seq` order is preserved without a
  client protocol change. Pushers/gateways without the RPC fall back to
  per-message `BatchPushToUsers`.
- Group fan-out splits one batch recipient set into up to `group_fanout_lanes`
  ordered lanes (default 4 for 1000 members); chunks remain sequential and a
  user always maps to one lane, so per-user `topic_seq` order is preserved.
  Batching is opportunistic (drain what is queued); there is no fill-wait knob.
- Group ACKs are aggregated: they do not write one `delivery_status` row per
  recipient/message, and at most one delivery receipt is emitted per
  `(topic, topic_seq)` per gateway. P2P/system ACKs still update inbox rows.
  Without this collapse, Web/SDK auto-ack turns a 1000-member group into O(N²)
  receipt traffic and a log storm when the receipt worker pool saturates.
- The agent trigger outbox is transactional with the message. The search
  index outbox is derived data and is enqueued best-effort after commit; a
  lost task can be rebuilt with `cmd/search-index`.

## 4.1 Hardening invariants (2026-12)

- Duplicate `client_msg_id` writes are read-repaired to one canonical
  `msg_id/topic_seq`; a changed payload is a conflict, not an idempotent retry.
  Duplicates emit a receipt-only repair, never a second recipient fan-out.
- Conversation unread is a count of stored messages, not a sequence
  subtraction. Read receipts use a CAS read cursor shared by HTTP and WS.
- Kafka transient dependency errors retry until recovery; only poison messages
  are dead-lettered. A DLQ replayer handles transient entries and parks entries
  that exceed its replay budget.
- Agent-outbox publishing is per-topic FIFO via a head row/state document; claim
  is a single indexed update, not a per-row `$lookup`.
- Snowflake ID generation fails closed before the Redis node lease can expire.
- Gateway WebSocket connections, msgworker background loops and job processes
  have bounded shutdown paths.

## 5. Messaging seam

```text
internal/messaging/            DTOs + ports only
internal/messaging/im/         adapters over IM application services
internal/messaging/mongo/      attachment adapter over the IM file store
internal/messaging/httpclient/ internal HTTP reply sender
internal/messaging/kafka/      agent-event publisher
```

Agent tools depend on `messaging.Reader`, `messaging.FileReader` and
`messaging.OutboxAdmin`, never on the IM storage implementation.

## 6. Configuration and lifecycle

- Job processes (msgworker, agent-worker, bot-worker) use Kratos `config` with a
  `-conf` flag and `internal/conf`.
- `configs/agent-worker.yaml` uses the same `Bootstrap` schema as the gateway.
- Environment variables only override YAML values and inject secrets.
  `LOG_LEVEL` defaults to `info`; debug logging at gateway/msgworker fan-out
  rates is intentionally opt-in.
- `NONOKA_ENV=production` enables fail-closed secret validation in the gateway
  and in `agent-worker` / `bot-worker` / `msgworker` (`internal/envguard`).
- Compose topologies run a one-shot `migrate` service before any app process
  and set `DB_MIGRATE=off` on application replicas. This prevents concurrent
  goose/`CREATE INDEX CONCURRENTLY` races during cold starts and rollouts.
- `/healthz` is liveness; `/readyz` checks the Kafka consumer's first read and
  PostgreSQL/MongoDB ping; `/metrics` exposes Prometheus.
- All Gateway `PushService` gRPC methods require `INTERNAL_PUSH_TOKEN` (sent by
  MsgWorker/AgentWorker). The gRPC port is an internal control-plane surface
  and must not be exposed publicly; an empty token is allowed only for local
  development and logs a warning at startup.

## 7. Current state

- IM code lives under `internal/im/...`; the old `internal/msgworker` package is gone.
- Agent code is split into `domain`, `port`, `app`, `app/admin`, `adapters`,
  `bootstrap`, `context`, `credential`, `eino`, `executor`, `fakeruntime`,
  `maintenance`, `mcp`, `metrics`, `ratelimit`, `runtimecache`, `skills`,
  `skillspec`, `store`, `sweeper`, `tools` and `worker`.
- The platform uses a flat, curated `model_catalog` with direct OpenAI-compatible
  endpoints; there is no separate LLM gateway in the repository.
- Self-service MCP (Streamable HTTP discovery, per-user credentials, SSRF guard,
  health checks, shared review) and versioned Skills are implemented. OAuth is
  intentionally deferred.
- Agent run events use the stream lane and a bounded Redis replay buffer;
  non-delta events are persisted in `agent_run_steps`.
- External bots use the signed webhook protocol in `docs/bot-protocol.md` and the
  reference SDK in `pkg/botsdk`.
- New API/storage code must follow the dependency rules above; do not reintroduce
  transport -> storage shortcuts.
