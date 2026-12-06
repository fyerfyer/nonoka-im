# Changelog

All notable changes to this project are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Lightweight closure v3 (2026-12)

- MsgWorker now exposes broker-side committed group lag, per-partition lag, fetch/processed/commit ages, in-flight/oldest-in-flight messages, `commit_pending`, and fetch/commit/DLQ-write failure counters. New Prometheus alerts cover consumer, commit and handler stalls plus stale lag data; `scripts/msgworker-recover.sh` provides bounded manual recovery (dry-run by default, sample agreement, 30m cooldown, 3 restarts per 6h) without changing Kafka offsets. There is still no in-process auto-restart.
- Job probe `/metrics` endpoints honor `OBSERVABILITY_METRICS_TOKEN`; msgworker and bot-worker expose `nonoka_db_pool_*` metrics, with saturation/wait-growth alerts.
- Wired previously registered IM push and idempotency counters, and added a bounded dynamic gateway-connection GC that closes stale/non-ready/shut-down connections and clears expired dial-failure cooldowns.
- K8s bench captures cAdvisor CPU/memory evidence as `resources.json` / `resource_pressure`, adds a `resource_evidence` gate, and supports optional token-protected pprof with `PROFILE=1`. `scripts/k8s-bench-sweep.sh` runs msgworker CPU/concurrency sweeps with dry-run default and automatic Helm rollback; chart assertions now total 185.
- Test dependencies now use dedicated host ports (PostgreSQL 5433, Redis 6381, MongoDB 27018, Kafka 9093, Meilisearch 7701, OpenFGA 8081) so integration tests can run beside the demo stack; demo ports remain 5432/6380/27017/9092/7700/8080.
- Added `make msgworker-recover`, `make alert-rules-test`, `make k8s-bench-test`, `make k8s-bench-sweep`, and a 45m `INTEGRATION_TIMEOUT`.
- Removed all tracked raw load-test reports. `test/loadtest/reports/` is now local-only and ignored except for its README; curated results remain in `docs/benchmarks/reports/`. The 2026-12-06 sustainable K8s run and a 3-variant msgworker CPU sweep both passed; see [2026-12-k8s-benchmark-v3.md](docs/benchmarks/reports/2026-12-k8s-benchmark-v3.md) and [2026-12-msgworker-tuning.md](docs/benchmarks/reports/2026-12-msgworker-tuning.md). CPU defaults unchanged because the sweep showed no clear improvement.
- Documented the remaining implementation limits and manual recovery boundaries in `docs/design/known-limitations.md`.

### Kubernetes HA closure (2026-12)

- Helm chart now has component flags and explicit profiles: IM-only (default), IM + external Bot, full Agent platform, production HA, multi-node kind HA lab and single-node quick lab. Disabled components render no dangling Deployment/Service/PDB/HPA/NetworkPolicy/ServiceMonitor.
- Chart correctness: gateway listen ports follow values; PDB depends on `max(replicas, hpa.minReplicas)`; HPA-enabled Deployments use the HPA floor; NetworkPolicy separates ingress/egress namespaces and supports probe/public CIDRs, extended data ports and migration egress; `agent-events` topic has one source; migration `DB_MIGRATE` cannot be overridden by `extraEnv`; headless gateway-grpc publishes not-ready addresses.
- Gateway dispatch resolves one node ID from `-node-id`/`GATEWAY_NODE_ID` and uses `dispatch.gateways` as the Redis-unavailable fallback; `/v1/dispatch/gateway` returns deduped URLs.
- Web client uses `gatewayUrls` for reconnect failover and supports `NEXT_PUBLIC_GATEWAY_ORIGINS` in CSP; the Go SDK discovery/rotation behavior is documented.
- Multi-node kind lab: 1 control-plane + 3 workers, Calico NetworkPolicy, metrics-server HPA, Traefik ingress, dependencies pinned to the control-plane, and `values-ha-lab.yaml` with PDB/HPA/fast Agent drill settings.
- New HA drills: Eviction-API PDB, node drain, rollout, HPA scale up/down, ingress failover, NetworkPolicy connectivity, topology spread, and Agent graceful/SIGKILL/sweeper drills with DB/Mongo/Kafka gates.
- New `scripts/k8s-bench.sh` K8s deployment regression harness (P2P/group/reconnect/agent) and opt-in `test/k8se2e`; kind remains a single-host lab, not a production capacity claim.
- HA closure hardening: NetworkPolicy peers normalize bare `podSelector` maps to `matchLabels`; Kafka topic creation retries metadata propagation across replicas; Kafka readers apply a default `read_timeout` so a broker/CNI blackhole cannot hang a partition reader forever; fake Agent runtime resolves the catalog model without requiring a provider key; gateway fault drills also gate Kafka Stable/lag 0 and DLQ delta 0; rollout gates `availableReplicas >= desired` instead of treating a maxSurge Pending pod as a capacity loss; the lab Kafka readiness probe is TCP and its CPU limit is 2, and msgworker HPA uses a 200m request so idle polling cannot pin it at max.
- The multi-node HA drill results are recorded in `docs/benchmarks/reports/2026-12-k8s-ha-drills.md`; the K8s bench results are in `docs/benchmarks/reports/2026-12-k8s-benchmark.md`.

### Release hardening (2026-12)

- Snowflake message IDs are now strings end-to-end in Web/Agent JSON; Web no longer converts them through `Number()`, Go SDK accepts both strings and numbers, and P2P/system ACKs resolve canonical messages by `topic_seq` instead of trusting a client-supplied 64-bit `msg_id`.
- Sending a message no longer advances the sender's `last_read_seq`; only an explicit read receipt may move the cursor, and a stale unread counter is repaired when a receipt covers the durable tail.
- `topic_seq` is allocated from the durable MongoDB per-topic allocator on every P2P message / group batch; process-local range reuse across Kafka rebalances was removed. The Redis fallback still writes the coarse `topic_seqs` backup.
- SDK `Sync` uses forward mode from `afterSeq=0`; `SyncAndMark` records the highest applied sequence; `RunStream` terminates on non-retryable 4xx, retries 5xx, and supports bot streams, citations, reconnect cancellation and per-topic send receipt keys.
- Gateway now has a process-wide queued-byte budget, lower per-connection caps, msgworker push-byte budget, compact conversation previews and cgroup-aware push shard count.
- Group sends re-check durable membership after OpenFGA; authorization dependency errors are retryable 5xx instead of permanent 403. Same-device reconnects evict the old socket across gateways; session/store failures fail closed.
- Agent runs re-check status/attempt before execution and reply, route terminal state/events through one finalizer, reconcile ambiguous `CompleteRun` commits, drain unstarted claims on shutdown, key `agent-events` by topic, and use a semantic tool-invocation ledger identity. Terminal events are claimed once in PostgreSQL so admin cancel/skip, the executor finalizer and the sweeper cannot write duplicate terminal events; retryable failures no longer emit a terminal `RunFailed` that closes the stream. A success marker plus a periodic repair scan recovers terminal events whose publish failed or whose worker crashed after the durable status write. Skill/MCP runtime policy revalidates visibility/review/targets and MCP CRUD cleans child rows.
- msgworker backfills `topic_seqs` from the highest persisted message seq before consuming, so an upgraded topic whose old coarse backup lagged behind cannot collide with existing `(topic, topic_seq)` rows. The merge is duplicate-safe and bounded to 5 minutes; upgrades from the Redis-fallback allocator require stopping all old msgworkers first.
- Coverage/read paths allow confirmed bot identities after OpenFGA topic access, and `agent-worker`/`bot-worker` now wire the durable group checker. A periodic agent-worker task reclaims terminal runs whose live event was never published, and a manual retry reopens the same run's live stream.
- The conversation coalescer flushes an evicted topic instead of dropping its unread delta when the in-memory topic map is full, and stale-unread repair uses a cursor compare-and-clear so a concurrently arriving message is not wiped.
- Gateway data/stream queue accounting now reserves the global byte budget on the timeout path as well, and close drains wait for in-flight senders. Same-device eviction publishes a bare old connection id (normalizing legacy `node|conn` values) so a cross-gateway login actually closes the old socket. MCP PATCH updates preserve omitted visibility/auth/transport fields, and legacy unsanitized MCP tool names are mapped at runtime with an authorization fallback to their old OpenFGA binding.
- `make test` now runs the full integration suite once; quickstart uses `configs/config.local-infra.yaml`; architecture tests are a declarative dependency matrix; CI checks `go mod tidy`, generated frontend proto, exact Go version and non-root Docker runtime.

### Documentation

- Added `docs/design/guarantees-and-limits.md` with the data ownership/consistency matrix, at-least-once delivery semantics, failure model, capacity boundaries and explicit non-goals; the README, AGENTS guide, architecture and operations docs now link to it.
- Added `docs/operations/deployment-matrix.md` covering IM-only / IM+Bot / Full × single/HA profiles, dependencies and required Secret keys, the `agent-events` topic requirement, IM-only API surface and SDK scope.
- Documented standalone HA profiles `values-im-ha.yaml` / `values-im-bot-ha.yaml` in the deployment matrix; profiles only select workloads and do not remove gateway dependencies or APIs. `values-ha.yaml` defaults to Traefik; `values-ha-nginx.yaml` is a legacy ingress overlay.
- Corrected Kubernetes docs: NetworkPolicy selectors are normalized by the chart helper (no longer "renders bare maps as-is"), Traefik is the recommended/default lab ingress, kind NodePort 30080 maps to host 18000, and the fake Agent runtime delay is 2s in the lab (150ms code default).
- Restructured `docs/` into getting-started, development, architecture, design, operations, reference, benchmarks and archive sections. The README and AGENTS guide are now concise entry points; historical plans and superseded reports moved to `docs/archive/` with status banners.
- Documented message delivery, Agent runtime, configuration, WebSocket protocol, metrics and troubleshooting from the current code. Fixed stale Redis sequence wording, Agent DTO fields and the `agent-events` key comment.
- Markdown is no longer hard-wrapped; `make docs-format` / `make docs-check` and a docs CI workflow enforce Prettier formatting and relative links.
- Removed the standalone `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md` and `SECURITY.md` governance files; contribution guidance now lives in the README and `docs/development.md`.

### Added

- Shared `internal/envguard` production-secret validation used by `agent-worker`, `bot-worker` and `msgworker`; `NONOKA_ENV=production` now rejects published demo/weak values and missing required secrets for `AGENT_WORKER_JWT_SECRET`, `AGENT_SECRET_KEY`, `BOT_SECRET_KEY` and `INTERNAL_PUSH_TOKEN`. Local/demo mode remains warning-only.
- Kubernetes/Helm app-HA path: a dependency-free chart for gateway, msgworker, agent-worker and bot-worker with a pre-upgrade migration hook, drain-aware probes, PDB/HPA/NetworkPolicy/Ingress values, and single-node kind lab dependencies. `make k8s-lint`, `make k8s-kind-up` / `k8s-kind-down`, and gateway/msgworker pod-kill drills are documented in `docs/operations/kubernetes.md`; gateway readiness now fails while draining and the SDK loadtest reports automatic reconnects. The first kind run is recorded in `docs/benchmarks/reports/2026-12-k8s-fault-drills.md` (application-layer lab evidence only).
- `make check-wire` plus a backend CI step that regenerates Wire and fails on `cmd/nonoka-im/wire_gen.go` drift, and a CI Docker build that exercises the repository `Dockerfile`.
- OpenFGA readiness barriers (`openfga-ready` / `openfga-ready-test`) for the demo, scale and test Compose stacks; `make test-deps-up` now uses `docker compose up --wait` instead of a fixed sleep.
- `CODE_OF_CONDUCT.md`, `docs/release.md` and `make vulncheck` for governance and manual release/security checks.
- Gateway admission controls: `gateway.max_connections`, `gateway.max_devices_per_user` (global Redis-backed device cap), `gateway.auth_timeout`, `gateway.ack_rate_limit`, and a 2 MiB JSON body limit. New metrics expose admission rejections and control-packet drops.
- SDK lifecycle/cancellation fixes: context cancellation survives the HTTP transport, retry delays are capped, and `pkg/botsdk` exposes an idempotent `Close`/`CloseIdleConnections`.
- Agent/MCP safety controls: topic-scoped file reads, actor/owner/platform- admin run-content access, MCP tool discovery size/count limits, and an allowlisted `key_ref` catalog surface.

### Changed

- The Docker image now defaults to a single config file (`/data/conf/config.yaml`) so mounting all of `configs/` no longer merges `config.docker.yaml`, `config.scale.yaml` and other overlays. Compose commands continue to pass an explicit `-conf` path.
- README quickstart now separates local `pnpm dev` (`:3000`) from the demo web container (`:3001`), documents the single-file Docker run example, and links the manual-route inventory that is absent from generated `openapi.yaml`.
- Corrected stale docs: `SECURITY.md` now targets 1.x, the bot protocol is marked stable v1, `docs/operations.md` describes inline MongoDB attachments and the actual outbox/search alert coverage, and `docs/architecture.md` / `web/app/README.md` package and route lists match the current tree.

### Fixed

- `make test-deps-up` no longer relies on a fixed `sleep 5`; every dependency must be healthy (and OpenFGA must answer `/healthz`) before it returns.
- Group membership revocation now persists PostgreSQL first, invalidates the member cache before live fan-out, retries cache/ACL side effects, and bounds a failed Redis invalidation to a 15 s shared-cache TTL. Group owners can no longer leave without transferring ownership.
- Client `client_msg_id` dedup is scoped by topic, so reusing an id in two conversations no longer causes a permanent duplicate-key failure.
- Partial group-batch writes fan out the committed subset before Kafka retries; mention-inbox failures no longer suppress live delivery.
- Coalesced unread deltas are clamped to the read cursor, preventing a batch that spans a read receipt from resurrecting already-read messages.
- Image/file resends deduplicate `(file, topic)` OpenFGA writes. Repeated shares no longer clear the global authorization cache on every message.
- Message/device/topic input bounds reject oversized client ids, device ids and group ids before they become storage keys.
- Agent approvals are fenced by run attempt: a cancel racing an approved resume cannot execute the side effect. Write-tool intent is recorded before the call, and transient reply-send failures retry with the stable client id.
- MCP shared-server edits reset review and disable binding until re-approved; shared/public `readOnlyHint` is not trusted; discovery and tool results are bounded.
- Gateway receipts validate canonical message ids and pushed sequence high-water marks, reject forged/out-of-range ACKs and group read receipts, and apply a separate control-packet rate limit.

## [1.0.0] - 2026-12-03

First public release. The Go module path is `github.com/fyerfyer/nonoka-im`; the reference web app lives in `web/app`.

### Added

- Gateway `/healthz` and `/readyz` probes, optional `OBSERVABILITY_METRICS_TOKEN` protection for `/metrics`, and token-gated pprof endpoints.
- Login/register/refresh and HTTP send rate limits backed by atomic Redis Lua scripts.
- Agent queue metrics for outbox publish age and dispatch-event age, plus W3C `traceparent` propagation from the gateway through Kafka to msgworker spans.
- `scripts/sdk-import-smoke.sh` / `make test-sdk-import` to verify that an external module can import the SDK.
- Optional `make im-retention` / `cmd/im-retention` batch purge for old IM messages, inboxes and mention inboxes, with dry-run and Meilisearch delete tasks.
- `NONOKA_TEST_OPENFGA_URL` / `OPENFGA_TEST_PORT` to run integration tests when the default OpenFGA port is occupied.
- `CONTRIBUTING.md`, `SECURITY.md`, issue/PR templates, and current architecture, API contract and bot protocol documents.

### Changed

- Module path migrated to `github.com/fyerfyer/nonoka-im`; SDK and bot SDK install instructions now use `go get`.
- `msgworker.persist_workers` became `consumer_workers` and `mailbox_queue_size` became `consumer_inflight_per_worker`; `group_batch_timeout` was removed because group batching is opportunistic.
- Group fan-out now splits recipients into up to `group_fanout_lanes` ordered lanes while preserving per-user `topic_seq` order.
- The agent replica matrix drains Kafka lag and `agent_runs` between combinations and reports pre/post metric deltas; the earlier 2/4/8 matrix is marked historical and contaminated. A clean 2026-12-03 matrix is recorded in `docs/agent-loadtest.md`; it force-recreates workers, raises the scale Postgres connection budget for 8 replicas and treats only counter decreases as process resets.
- Current-release perf gates revalidated `ack-50k` and `ack-100k` with zero drops, DLQ and Kafka lag (`perf-gates-20261203-153404`), and a 2-gateway / 3-msgworker validation covered group fan-out, P2P distribution and a msgworker stop/rebalance (`multiworker-20261203`).
- CI now checks Go formatting, runs the frontend linter and verifies the SDK import path; it also runs the race-detector subset and release-gate scenarios.
- SDK `Close` is deterministic and bounded; conversation and topic-sequence caches are bounded LRUs.

### Fixed

- Clients can no longer publish server-only agent cards or reserved voice messages; media payloads and attachment ownership are validated before Kafka.
- Group delivery ACKs are rejected for topics the connection never received, preventing receipt spoofing.
- Weak registration credentials are rejected, and `NONOKA_ENV=production` fails closed when the published demo JWT secret is still configured.
- Username length validation now matches the PostgreSQL `varchar(50)` column (3-50 characters) instead of the previous 32-character cap.
- Access tokens encode `user_id` as a string and all transports parse legacy numeric claims through one helper, avoiding float64 precision loss.
- The demo/scale Kafka health check now has a start period and more retries, so a fresh volume no longer aborts the first `make demo` run.

### Removed

- Dead Bifrost auth helper, stale `delivery_status` sharding references, and obsolete phase/refactor documents (historical notes remain in `docs/history/`).
