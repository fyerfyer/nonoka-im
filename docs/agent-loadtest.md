# Agent end-to-end load test

`cmd/agent-load` is a public-API load generator for the Nonoka Agent platform.
It registers IM users, creates and publishes agents, sends P2P messages to an
agent bot, and measures the time from the send attempt to the terminal agent
run event delivered over WebSocket. It uses only `pkg/sdk`; it never reads
PostgreSQL, MongoDB, Redis or Kafka directly.

`scripts/agent-replica-matrix.sh` drives that generator against the scale
stack while varying the number of `agent-worker` replicas, then writes one JSON
report and raw per-worker metrics per combination.

## Prerequisites

- A running stack exposing the public HTTP + WebSocket APIs.
- The Agent runtime configured. For repeatable, zero-model-cost runs start the
  scale stack with the fake runtime:

  ```bash
  AGENT_FAKE_RUNTIME=1 AGENT_FAKE_RUNTIME_DELAY=150ms \
    AGENT_WORKER_REPLICAS=2 \
    make demo-scale
  ```

- A seeded model catalog. `agent-worker` seeds the first catalog row on startup
  from `LLM_BOOTSTRAP_*`; the generator selects the first enabled, curated
  model (preferring `supportsTools`). Without a bootstrapped model, setup fails
  with a clear "model catalog is empty" error.
- Go 1.25 for `go run` / `go build`.

The scale Postgres must allow the replica pools. At 8 agent workers the direct
pools total 520 connections (2 gateways x 50, 3 msgworkers x 50, 8 agent
workers x 30, bot-worker x 30), so the matrix script raises
`POSTGRES_MAX_CONNECTIONS` to 800 by default. If you use `REUSE_STACK=1`, start
that stack with the same value or use PgBouncer; otherwise the 8-replica row
will stall at the database connection limit rather than on Agent throughput.

Scale-stack ports (from `deploy/compose/scale.yml`):

| Endpoint | Address |
| --- | --- |
| nginx HTTP API | `http://127.0.0.1:18000` |
| gateway-1 WebSocket | `ws://127.0.0.1:8001/ws` |
| gateway-2 WebSocket | `ws://127.0.0.1:8002/ws` |

The single-node demo exposes `http://127.0.0.1:8000` and
`ws://127.0.0.1:8000/ws`, which are the generator defaults.

## Quick start

Run against one gateway (defaults: 32 users, 0.5 msg/s/user, 30 s window):

```bash
go run ./cmd/agent-load
```

Run against the scale stack with a shared agent:

```bash
go run ./cmd/agent-load \
  -base-url http://127.0.0.1:18000 \
  -gateways ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws \
  -users 32 -hot-agents 1 -rate 0.5 -duration 30s \
  -out /tmp/agent-load.json
```

The JSON report is written to `-out`; progress goes to stderr. `-json` prints
the same report as one compact JSON object on stdout (useful for scripts) and
still writes `-out` when set. Without `-json`, a human-readable summary is
printed to stdout.

## Setup and state reuse

Each run normally performs:

1. Register + login `-users` fresh users (`agentload-<timestamp>-<index>`).
2. List models and choose one (`-model-id` overrides).
3. Create and publish agents.
4. Share shared agents with every non-owner user that will message them. The
   agent worker re-checks `can_use` for the actor, so this step is required for
   `-hot-agents` runs.
5. Build one P2P topic per user: `p2p_<userID>_<botUserID>`.
6. Connect every user to a WebSocket gateway and start the load windows.

Registration/login and agent creation are outside the measured window.

To separate setup from measurement (or reuse a pool), write a state file and
pass it to later runs:

```bash
go run ./cmd/agent-load -setup-only -users 32 -state-file /tmp/agent-state.json
go run ./cmd/agent-load -users 32 -state-file /tmp/agent-state.json \
  -rate 0.5 -duration 30s
```

The state file contains access tokens, so it is written with mode `0600`. JWT
TTL is typically one hour; a stale state file will produce connect/auth
failures. If `-state-file` does not exist on a normal (non-`-setup-only`) run,
the generator performs setup and writes it first. State is tied to the issuing stack's JWT secret: tokens generated
for one deployment do not work against another.

The state file stores each user's `userId`, `token`, `agentId`, `botUserId`
and derived `topic`, plus the agent list, selected model and topology. A later
run with fewer `-users` uses a prefix of the pool; asking for more users than
the state contains is an error (rerun setup). Other setup flags (`-agents`,
`-hot-agents`, `-model-id`) are ignored while reusing state; rerun setup to
change the topology.

## Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `-base-url` | `http://127.0.0.1:8000` | HTTP API for auth, models, agents and sends. |
| `-gateways` | `ws://127.0.0.1:8000/ws` | Comma-separated WebSocket gateways. Users are phase-rotated across them. |
| `-users` | `32` | Number of load users. |
| `-agents` | `0` | Total agents to create. `>0` overrides `-hot-agents` and assigns users round-robin. |
| `-hot-agents` | `1` | Users distributed across this many shared agents. `0` or `>= users` means one agent per user. |
| `-rate` | `0.5` | Messages/second/user. One send loop per user uses absolute deadlines; missed ticks are skipped and counted. |
| `-duration` | `30s` | Measured window. |
| `-warmup` | `5s` | Traffic before measurement; counters, latencies and correlation state reset afterwards. |
| `-cooldown` | `5s` | Keep clients connected after the measured window so late terminal events can drain. |
| `-password` | `pass123456` | Password for generated users. |
| `-model-id` | `0` | Model catalog ID. `0` picks the first enabled curated model, preferring `supportsTools`. |
| `-setup-concurrency` | `4` | Concurrency for register/login, agent create/publish/share and WebSocket connects. |
| `-out` | empty | Write the JSON report to this path. |
| `-state-file` | empty | Reuse a setup state file; `-setup-only` writes it. |
| `-setup-only` | `false` | Perform setup, write `-state-file`, exit. Requires `-state-file`. |
| `-json` | `false` | Print a compact JSON report to stdout. |

### `-hot-agents` and `-agents`

- `-agents 0 -hot-agents 1` (the command default): one published agent owned by
  user 0, shared with all other users. All users send to the same bot user.
- `-agents 0 -hot-agents 4`: four agents; users are assigned round-robin.
- `-agents 0 -hot-agents 0` (or `>= -users`): one agent per user.
- `-agents N`: create exactly N agents and assign users round-robin, regardless
  of `-hot-agents`.

For a hot shared agent, remember the server-side quota applies to that agent.
A 30 s run at 0.5 msg/s/user with 32 users creates roughly 480 measured runs
plus warmup traffic; the default per-agent daily run quota is below that on
some deployments. Use per-user agents (`-hot-agents 0`) or raise the agent
quota before running a large hot-agent test.

## How correlation and latency work

Each user has one SDK client, one WebSocket connection and one
`Realtime.SubscribeWithBuffer` channel. Sends use `Messages.SendText`; the SDK
generates an idempotency key and the returned durable message ID is the trigger
message ID.

The event loop matches terminal run events by
`(userID, RunEvent.TriggerMsgID)`. Latency is measured from the scheduled send
attempt start to the locally observed terminal event. If a terminal event
arrives before `Messages.Send` has returned the trigger ID (the send receipt
and run event share a socket), it is held briefly and matched when the send
completes.

Only terminal events (`completed`, `failed`, `cancelled`) are counted.
Heartbeats, deltas, tool events and unknown trigger IDs are ignored. The
generator relies on live WebSocket delivery; it does not poll run replay for
sends that never receive a terminal event, so a dropped event is reported as a
timeout rather than recovered.

## Splitting the end-to-end latency

The generator's `latency_ms` covers every stage after the send attempt. Use the
server-side Prometheus histograms to see which stage owns the delay:

| Stage | Series | Process |
| --- | --- | --- |
| Outbox row created -> Kafka publish | `nonoka_agent_outbox_publish_age_seconds` | msgworker |
| IM message timestamp -> `agent_runs` row | `nonoka_agent_worker_dispatch_event_age_seconds{class}` | agent-worker dispatcher |
| Run created -> claimed | `nonoka_agent_queue_wait_seconds{class}` | agent-worker executor |
| Claimed -> terminal event | `nonoka_agent_worker_run_duration_seconds{class}` | agent-worker executor |

`dispatch_event_age_seconds` includes IM persistence, the Mongo outbox relay
and the `agent-events` consumer before a run row exists; it is the gap that a
replica-only matrix cannot fix. `outbox_publish_age_seconds` isolates the relay
itself. Both skip missing or future timestamps and observe only successfully
created runs / published rows.

All four are cumulative per process. In a matrix run, always compare the
pre-window and post-window scrape rather than reading the post-window sample as
that combination's result. The script writes both scrapes and a
`*-metrics-delta.json` summary.

The gateway Kafka producer adds a W3C `traceparent` header derived from its
active span. The msgworker starts `im.persist` / `im.persist_batch` child spans
from that header, and the agent outbox event copies the msgworker span context,
so Jaeger shows gateway -> Kafka -> msgworker -> agent dispatch in one trace
when the gateway process has a tracer provider. Without an active gateway span
the header is omitted and the async trace starts at the msgworker.

## Reading the report

| Field | Meaning |
| --- | --- |
| `users` | Users with a successful WebSocket connection; `configured_users` is the requested count. |
| `agents` | Distinct agents used by active users; `agent_count` is how many were created. |
| `hot_agents` | Effective shared-agent pool size from the setup topology (0 means one agent per user or `-agents` mode). |
| `rate` / `duration` | Requested per-user rate and actual measured-window seconds. |
| `sent` | Sends that returned a durable trigger message ID. |
| `send_errors` | Failed sends, including sends that never yielded a trigger ID. |
| `runs_completed` / `runs_failed` / `runs_cancelled` | Terminal run events observed in the measured window. |
| `timed_out` | Sends still pending after cooldown; no terminal event was observed. |
| `throughput_per_sec` | Completed runs divided by the actual measured seconds. |
| `latency_ms` | Send attempt -> terminal event, in milliseconds: `count`, `mean`, `min`, `p50`, `p95`, `p99`, `max`. Failed and cancelled runs are included because they are terminal. |
| `send_latency_ms` | HTTP send/accept latency. If this is small but `latency_ms` is large, the delay is in IM dispatch (`im-messages` / outbox / `agent-events`) or the agent worker, not in the load generator. |
| `pending_at_end` | Queue depth (sent but not completed) when the measured window closed. |
| `pending_peak` | Highest queue depth observed during the window; a rising peak means clients outran workers. |
| `skipped_ticks` | Scheduler ticks skipped because a user's send loop was behind. |
| `connect_errors` | Users that failed to open/auth a WebSocket. |
| `run_tokens` | Token totals reported by terminal events (zero under the fake runtime). |
| `timestamps` | Start, warmup, measured window and finish times. |

A clean fake-runtime run normally shows `send_errors=0`, `timed_out=0`, and
latency close to the configured `AGENT_FAKE_RUNTIME_DELAY` plus queueing.

## Replica matrix

`scripts/agent-replica-matrix.sh` starts (or reuses) the scale stack with
`AGENT_FAKE_RUNTIME=1`, sets `KAFKA_AGENT_EVENT_PARTITIONS` and
`AGENT_WORKER_REPLICAS`, and runs the generator once per replica count.

> **The earlier 2/4/8 matrix (2026-12-02) is not a valid replica comparison.**
> That script captured only a post-window `/metrics` scrape and moved to the
> next combination as soon as the generator exited. It never waited for
> `agent_runs` to drain or for consumer lag to reach zero, so the raw counters
> were cumulative and runs from one row were still queued/running while the
> next row was measured. The numbers mixed the current row's admission latency
> with the previous row's backlog. Treat those numbers as **historical and
> contaminated**; the clean 2026-12-03 matrix below supersedes them.

### Clean 2/4/8 matrix (2026-12-03)

Measured with the corrected isolation gates: 64 partitions, 32 users at
0.5 msg/s (16 offered/s), 30 s window, 150 ms fake runtime, 64 agent-event
partitions, 12 vCPU host. Raw report:
[`test/loadtest/reports/agent-matrix-20261203-060930/summary.md`](../test/loadtest/reports/agent-matrix-20261203-060930/summary.md).

| replicas | sent | completed | timed out | throughput/s | send p50/p95 ms | e2e p50/p95/p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 480 | 480 | 0 | 16.00 | 41.6/138.8 | 370.0/785.6/925.6 |
| 4 | 480 | 480 | 0 | 16.00 | 36.2/139.5 | 370.3/575.3/873.2 |
| 8 | 480 | 480 | 0 | 15.87 | 48.8/166.6 | 352.9/579.6/682.1 |

All rows passed the pre/post Kafka-lag and `agent_runs` drain gates with an
empty queue; metric deltas had zero negative counters (only gauge/timestamp
series moved down). The 8-replica row force-recreated every agent worker and
ran the scale Postgres with `POSTGRES_MAX_CONNECTIONS=800`; its direct pool
budget would otherwise exceed the default 500.

This is a latency/isolation comparison, not a saturation curve: 2 replicas
already kept up with 16 offered/s, so 2 and 4 are flat and the 8-row tail is
within run-to-run host noise. To measure scaling capacity, raise `USERS` or
`RATE` until the post-window queue/lag gate starts to fail, and compare rows
only from that same run.

Each combination is now isolated end to end:

1. Scale `agent-worker` to the requested replica count and wait for readiness.
2. Wait for `agent-events` consumer lag to reach 0 and for every
   `queued`/`running` row in `agent_runs` to finish (pre-window gate).
   `waiting_approval` rows are reported but do not block the gate because they
   are not consuming a worker.
3. Scrape agent-worker and msgworker `/metrics`, and snapshot queue counts and
   the oldest active `created_at` age.
4. Run the generator; snapshot the queue immediately (the backlog carried into
   the drain), then wait for lag 0 and for `agent_runs` to drain (post-window
   gate).
5. Scrape metrics and queue stats again, dump the consumer group, and compute
   `after - before` for every `nonoka_*` series. Each replica row force-recreates
   all agent workers before the pre-window scrape, so per-process counters start
   from zero for that row. Only decreasing counters (`_total`, histogram
   `_count`/`_sum`/`_bucket`) are treated as a restart; gauges and timestamp
   series may legitimately move down.

```bash
# Default: replicas "2 4 8", 64 partitions, 32 users @ 0.5 msg/s, 30 s
./scripts/agent-replica-matrix.sh

# Larger matrix; one agent per user, two partition counts
REPLICAS="2 4 8 16" PARTITIONS="64 128" USERS=64 RATE=1 DURATION=60s \
  ./scripts/agent-replica-matrix.sh

# Keep the stack for follow-up work
KEEP=1 ./scripts/agent-replica-matrix.sh
```

The matrix defaults to `HOT_AGENTS=0` (one agent per user) so the single-agent
daily-run quota does not cap the replica comparison. Set `HOT_AGENTS=1` (and
raise the deployment's agent quota) to exercise the hot shared-agent path.

`REQUIRE_LAG_ZERO` and `REQUIRE_QUEUE_IDLE` default to `1`: a gate timeout fails
the matrix instead of silently measuring a backlog. Set either to `0` only for
a diagnostic run, and label the result accordingly. `LAG_WAIT_TIMEOUT` and
`QUEUE_DRAIN_TIMEOUT` bound the gates; a busy or stuck queue needs a longer
timeout or an explicit reset.

Kafka CLI discovery tries `kafka-consumer-groups`,
`kafka-consumer-groups.sh` and `/opt/kafka/bin/kafka-consumer-groups.sh` inside
the discovered Kafka container, using `kafka:19092` then `localhost:19092`.
Override with `KAFKA_CONTAINER` / `KAFKA_BOOTSTRAP` if you run a different
topology. Lag failures print the exact describe command to run.

Environment knobs: `REPLICAS`, `PARTITIONS`, `USERS`, `RATE`, `DURATION`,
`WARMUP`, `COOLDOWN`, `HOT_AGENTS`, `AGENTS`, `AGENT_FAKE_RUNTIME_DELAY`,
`BASE_URL`, `GATEWAYS`, `MSG_WORKERS`, `AGENT_EVENTS_GROUP`, `KAFKA_CONTAINER`,
`KAFKA_BOOTSTRAP`, `SETUP_CONCURRENCY`, `LAG_WAIT_TIMEOUT`,
`QUEUE_DRAIN_TIMEOUT`, `REQUIRE_LAG_ZERO`, `REQUIRE_QUEUE_IDLE`, `SETTLE_SECS`,
`OUT_DIR`, `KEEP`, `REUSE_STACK`, `BUILD`, `POSTGRES_MAX_CONNECTIONS`.

Reports are written to
`test/loadtest/reports/agent-matrix-YYYYMMDD-HHMMSS/`:

- `replicas-<n>-partitions-<p>.json` — one generator report per combination.
- `replicas-<n>-partitions-<p>.log` — generator stderr/stdout.
- `replicas-<n>-partitions-<p>-metrics-before-<container>.txt` and
  `...-metrics-after-<container>.txt` — raw pre/post `/metrics` scrapes from
  every agent-worker replica and every msgworker.
- `replicas-<n>-partitions-<p>-metrics-delta.json` — `after - before` for every
  `nonoka_*` series plus selected mean latencies. This is the only worker
  counter source the summary may use for that combination.
- `replicas-<n>-partitions-<p>-queue-before.txt`,
  `...-queue-at-end.txt`, `...-queue-after.txt` — queued/running/
  waiting_approval counts and the oldest queued/running run age. `at-end` is
  captured before the post-window drain; `after` must show zero queued/running.
- `replicas-<n>-partitions-<p>-consumer-group.txt` — Kafka consumer-group
  description after the post-window drain.
- `summary.md` — generator results plus a server-side delta table (queue state,
  runs executed, claim/run/queue-wait/event-age/outbox-age means).
- `environment.txt` — the exact matrix inputs.

The script cleans the scale stack with `docker compose down -v` on exit unless
`KEEP=1`. Set `REUSE_STACK=1` only when you intentionally want to reuse a
running stack; it will not be torn down. A counter reset in the delta (worker
restart mid-combination) is flagged in the summary; rerun that combination.

## Limitations

- **Fake runtime is not a model benchmark.** `AGENT_FAKE_RUNTIME=1` skips the
  LLM call. These numbers isolate queue/claim/stream/worker behavior, not
  provider latency, token throughput or cost.
- **Local lab numbers are not a production SLA.** One Docker host, shared CPU,
  container networking, a single load-generator process and one broker are all
  in the measurement path. Compare rows from the same host and run.
- **One generator process.** At high user counts or fan-out the generator
  itself (WebSocket parsing, JSON, GC) becomes the bottleneck. Watch
  `skipped_ticks`, `send_errors` and the report timestamps before blaming the
  server; split into shards for larger runs.
- **Live WebSocket only.** Terminal events are transient. A dropped event is
  counted as `timed_out`; the generator does not recover it from HTTP replay.
- **Partitions cap parallelism.** Replicas above `PARTITIONS` leave workers
  idle. The matrix warns when that happens.
- **Per-user and per-agent quotas still apply.** Hot shared-agent runs are
  limited by the deployment's agent concurrency/daily-run quotas; per-user
  agents spread that cost and are the matrix default. Long or high-rate runs
  can also hit the per-user daily run/token quota before the window ends.
- **JWT TTL.** Reusing a state file after the access-token TTL causes connect
  failures. Rerun setup in that case.
- **End-to-end includes IM dispatch.** At high message rates the observed
  latency can be dominated by `im-messages` consumption, the Mongo
  `agent_event_outbox` relay, or the `agent-events` consumer before an
  `agent_runs` row is created. Compare `send_latency_ms`,
  `nonoka_agent_outbox_publish_age_seconds`,
  `nonoka_agent_worker_dispatch_event_age_seconds` and
  `nonoka_agent_queue_wait_seconds` before concluding that the agent worker
  pool is the bottleneck. A scale matrix that only raises worker replicas
  cannot fix an upstream IM dispatch bottleneck.
- **Cumulative metrics need a baseline.** Every worker counter and histogram is
  cumulative for the life of the container. This includes
  `runs_total`, `dispatch_total`, claim histograms and the outbox publish-age
  histogram. Always subtract the pre-window scrape; a post-window sample alone
  includes earlier combinations. The matrix writes `*-metrics-delta.json` for
  this reason, and flags a negative delta (worker restart) as contaminated.
- **Queue drains are part of the experiment.** A combination is only valid when
  the pre- and post-window gates both reach lag 0 and zero queued/running
  `agent_runs`. If a gate times out, fix the backlog or raise the timeout and
  rerun the combination; do not compare a row measured on top of leftover
  work. `waiting_approval` rows are excluded from the gate but still shown in
  the queue snapshot.
