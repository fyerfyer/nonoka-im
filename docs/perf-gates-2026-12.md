# Perf gates and hardening drills — runbook (2026-12)

Status: tooling and runbooks are in place. The 2026-12-01 reference run below
has measured `ack-50k` and `ack-100k` numbers; the Kafka broker fault drill and
the 2026-12-01 Mongo write benchmark are marked `not measured`. Fill new results
from `summary.json` after a real run. Do not copy numbers from a different host
or durability profile.

This runbook covers:

1. `scripts/perf-gates.sh` — 1000-member group fan-out / ACK gates.
2. `deploy/compose/kafka-ha.yml` + `scripts/fault-kafka.sh` — 3-broker Kafka
   failure drill.
3. `cmd/mongo-bench` — P2P inbox write benchmark with majority writes.

All three are lab tools. They do not change the application, the default demo
topology, or production configuration.

## 1. Reference fan-out gates

The gate matrix uses one group containing `USERS=1000` users and eight
load-generator shards. Each shard connects its own token slice and sends into
the same group topic, so the gateway and msgworker see one 1000-member group.

| Scenario | Rate | AUTO_ACK | Expected group fan-out | What it proves |
| --- | ---: | --- | ---: | --- |
| `push-100k` | 0.1 msg/s/user | 0 | 100 msg/s × 1000 = **100k push/s** | fan-out and gateway notify lane |
| `ack-100k` | 0.1 msg/s/user | 1 | 100k notify ACKs/s | ACK/receipt control lane at 100k/s |
| `ack-50k` | 0.05 msg/s/user | 1 | 50k notify ACKs/s | lower-rate soak with ACKs |

**ACK accounting caveat:** Nonoka exposes `gateway_messages_pushed_total`,
`gateway_receipt_dropped_total`, `gateway_control_dropped_total` and
`gateway_receipt_dropped_total`, but no dedicated inbound-notify-ACK counter.
With `AUTO_ACK=1`, the load generator sends one `CMD_ACK_BATCH` per received notify batch, so
the scheduled fan-out rate is the ACK-ingress estimate. The gate checks:

- the generator actually scheduled the target fan-out rate;
- the gateway's push counter reflects that fan-out;
- publish ACKs observed by clients stay above 99%;
- receipt/control drops stay at zero;
- Kafka lag returns to zero.

Do not present the ACK number as a server-side counter measurement. It is
"ACK ingress implied by delivered notifies + zero dropped receipt/control
frames", and the raw snapshots are kept so the claim can be audited.

### Lean perf stack

`make demo-perf` is the recommended stack for this gate. It starts only
`migrate`, `gateway-1`, `gateway-2`, `msgworker`, `nginx` and their required
infrastructure (`postgres`, `redis`, the 3-node `mongo` replica set, `kafka`,
`openfga`). It deliberately does not start `web`, `agent-worker`, `bot-worker`,
`meilisearch` or `jaeger`:

```bash
make demo-perf            # MSG_WORKERS=3 by default
MSG_WORKERS=4 make demo-perf
KAFKA_CPUS=6 GATEWAY_CPUS=2 make demo-perf
make demo-perf-down
```

Run `make demo-perf-down` (or `make demo-down`) first if `make demo-scale` is
already up: explicitly selected services are not started twice, but containers
that are already running are left alone.

The recipe names the services explicitly and passes lean resource defaults per
service (all overridable from the shell or the command line):

| Service | Default limit | Override |
| --- | ---: | --- |
| Kafka | 4 CPU | `KAFKA_CPUS` |
| Each gateway | 2 CPU | `GATEWAY_CPUS` |
| Each msgworker | 2 CPU | `MSGWORKER_CPUS` |
| Each Mongo node | 1.5 CPU | `MONGO_CPUS` |
| PostgreSQL | 1.5 CPU | `POSTGRES_CPUS` |
| Redis | 0.5 CPU | `REDIS_CPUS` |
| nginx | 1 CPU | `NGINX_CPUS` |

The stack uses `configs/config.perf.yaml` (selected with `IM_CONFIG`; the scale
default remains `config.scale.yaml`). The 2026-12-01 result below was run on
`config.scale.yaml` with search enabled for a stricter durability/write-path
check; `config.perf.yaml` is the lighter default. Relative to `config.scale.yaml`
`config.perf.yaml`:

- keeps the scale ports and two-gateway dispatch topology;
- keeps durability: Kafka `required_acks: all`, Mongo `write_concern: majority`;
- disables message search, removing the Meilisearch dependency and the
  search-only Mongo indexes/relay from the write path;
- raises `msgworker.group_batch_size` to 32 and
  `conversation_flush_interval` to 1s.

A 3-broker Kafka cluster with RF=3 is a **separate** HA/fault profile
(`deploy/compose/kafka-ha.yml`, `scripts/fault-kafka.sh`). This gate runs the
single-broker lean stack unless you deliberately point `KAFKA_CONTAINER` /
`KAFKA_BOOTSTRAP` at an HA broker; do not mix RF=1 and RF=3 results. The
2026-11-30 measurements later in this file were taken on `config.scale.yaml`
(Kafka 2 CPU, search enabled); record the profile next to any new result before
comparing.

### Prerequisites

- Running `make demo-perf` (recommended), `make demo-scale`,
  `make demo-cluster`, or an equivalent 2-gateway stack with `msgworker-group`.
- `/metrics` on both gateways (`8001`, `8002`) and on each msgworker. The
  script discovers gateway/msgworker containers; otherwise set
  `METRICS_URLS`.
- Kafka container discoverable by Docker for the lag gate. Set
  `KAFKA_CONTAINER` / `KAFKA_BOOTSTRAP` (container-local, usually
  `localhost:19092`) if auto-discovery picks the wrong one.
- 1000 tokens. Token setup runs outside the measured window; JWT TTL is about
  one hour, so the script regenerates tokens older than 55 minutes by default.
- Enough host CPU for eight load-generator processes. The load generator runs
  outside the service CPU limits.

### Run

```bash
make loadtest   # optional; perf-gates builds bin/loadtest if stale

./scripts/perf-gates.sh

# Focused run with cached tokens:
SCENARIOS=push-100k SKIP_SETUP=1 ./scripts/perf-gates.sh

# Direct dual-gateway targets (bypassing nginx) and explicit metrics:
GATEWAYS='ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws' \
BASE_URL='http://127.0.0.1:8001' \
METRICS_URLS='gw1=http://127.0.0.1:8001/metrics,gw2=http://127.0.0.1:8002/metrics' \
./scripts/perf-gates.sh

# Lean stack + CPU profiles for every scenario:
make demo-perf
PROFILE=1 ./scripts/perf-gates.sh

# Print the plan without building, connecting, or running load:
DRY_RUN=1 ./scripts/perf-gates.sh
```

`BASE_URL`/`WS_URL` default to nginx on `:18000`; this exercises both gateways
while keeping token/group setup on one HTTP endpoint. The script creates one
group before the first scenario and reuses its topic for all scenarios.

### CPU profiles (`PROFILE=1`)

`PROFILE=1` discovers the gateway and msgworker containers with Docker and, for
each scenario, starts one background CPU profile per container through the
existing pprof listener (`:8000` for gateways, `:9001` for msgworkers):

```bash
PROFILE=1 PROFILE_SECONDS=30 ./scripts/perf-gates.sh
```

The pprof sample window is server-side (`/debug/pprof/profile?seconds=N`);
profiles start with the scenario and run concurrently with the load generator.
Before and after each measured run the script snapshots the container cgroup
`cpu.stat` (`nr_throttled` / `throttled_usec`). Artifacts land in the scenario
metrics directory:

```text
push-100k/metrics/profiles/          PROFILE=1: one .pprof per container
push-100k/metrics/cgroup/before/     PROFILE=1: one .cpu.stat per container
push-100k/metrics/cgroup/after/
```

Profiling is best-effort and diagnostic: a missing pprof endpoint or cgroup
file produces a warning and a `.failed` marker, not a gate failure. It requires
Docker plus pprof endpoints that are not disabled
(`OBSERVABILITY_PPROF_DISABLED` unset); `DRY_RUN=1` never touches Docker.

### Outputs

`test/loadtest/reports/perf-gates-YYYYMMDD-HHMMSS/`:

```text
summary.json                    overall pass/fail + per-scenario summaries
summary.md                      human-readable matrix
push-100k/
  loadtest.log                  loadtest-group.sh stdout/stderr
  loadtest/shard-*.json         per-shard reports
  loadtest/aggregate.json       summed sends/ACKs/latencies
  metrics/before/*.prom         gateway + msgworker snapshots
  metrics/after/*.prom
  metrics/profiles/*.pprof      PROFILE=1: 30 s CPU profiles per container
  metrics/cgroup/before/*.cpu.stat   PROFILE=1: throttling before the run
  metrics/cgroup/after/*.cpu.stat
  summary.json / summary.md     gates, deltas, failures
ack-100k/...
ack-50k/...
metrics/probe/                  preflight endpoint capture
```

### Gate thresholds

Defaults are in `scripts/perf-gates.sh`; override with environment variables.

| Gate | Default | Source |
| --- | --- | --- |
| Scheduled fan-out rate | `target × 0.98` | aggregate `total_sent × active_users / duration` |
| Sent deficit | ≤ 1.0% | aggregate `sent_deficit_pct` |
| Publish ACK ratio | ≥ 99.0% | aggregate `ack_ratio_pct` |
| Active users | ≥ 99% of 1000 | aggregate `active_users` |
| Client failures | 0 | aggregate send/connect/auth failures |
| Gateway push delta | ≥ expected × 0.98 | `nonoka_gateway_messages_pushed_total` |
| Gateway publish/ACK delta | ≥ sent × 0.98 | `nonoka_gateway_messages_published_total` |
| Msgworker consumed/processed | ≥ sent × 0.98 | `nonoka_msgworker_messages_*_total` |
| Gateway push/control/receipt drops | 0 | gateway drop counters |
| Msgworker push drops | 0 | `nonoka_msgworker_push_dropped_total` |
| DLQ | 0 | `nonoka_msgworker_kafka_dlq_total` |
| Kafka lag | 0 | `kafka-consumer-groups --describe` |

The script exits non-zero if any selected scenario fails; all selected
scenarios still run so one run produces a comparable matrix.

### Recording results

#### Reference run (2026-12-01, 12 vCPU host)

The final measured run used `config.scale.yaml` (search enabled, 2 gateways,
3 msgworkers, nginx, 12 Kafka partitions, `acks=all`, MongoDB 3-node majority).
Raw report: `test/loadtest/reports/perf-gates-20261201-002136/`.

| Scenario | Offered msg/s | Expected push/s | Gateway push/s | Sent | Publish ACK % | Push P99 | ACK P99 | Receipt P99 | Drops | DLQ | Lag after | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `ack-50k` | 50 | 50000 | 58450 | 1500 | 100% | 691 ms | 664 ms | 820 ms | 0/0/0 | 0 | 0 | pass |
| `ack-100k` | 100 | 100000 | 116897 | 3000 | 100% | 1059 ms | 860 ms | 1185 ms | 0/0/0 | 0 | 0 | pass |

Cgroup snapshots from that run showed gateway and hot msgworker with zero
throttled periods; Kafka had 141 periods / 13.4s, and nginx (1 CPU) had
809 periods / 112.8s. The next headroom item is nginx/LB, not the Go services.
These are lab numbers on one host, not a production SLA.

#### Revalidation run (2026-12-03, 12 vCPU host)

Same `config.scale.yaml` profile (2 gateways, 3 msgworkers, 12 Kafka
partitions, 3-node MongoDB majority), 1000 users, 8 shards, 120 s measured
window, no CPU profiling. Raw report:
`test/loadtest/reports/perf-gates-20261203-153404/`.

| Scenario | Sent | Gateway push/s | ACK ratio | Drops | DLQ | Lag after | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `ack-50k` | 6000 | 54275 | 100% | 0/0/0 | 0 | 0 | pass |
| `ack-100k` | 12000 | 108060 | 99.483% | 0/0/0 | 0 | 0 | pass |

This run revalidated the current release after the JWT/retention/CI changes.
It did not capture P99 or cgroup snapshots; the 2026-12-01 run above remains
the source for those. `ack-100k`'s client ACK ratio is above the 99% gate but
below 100%; the load generator's cooldown drain and the gate's tolerance are
documented in the scenario `summary.json`.

#### Post-hardening smoke (2026-12-03)

After the gateway admission/ACK changes, a short lean-stack smoke was run with
`DURATION=30s WARMUP=5s COOLDOWN=10s SCENARIOS=ack-50k` on `config.perf.yaml`
(2 gateways, 3 msgworkers, 1000 users, 8 shards). Raw report:
`test/loadtest/reports/perf-gates-20261203-195022/`.

| Scenario | Sent | Gateway push/s | ACK ratio | Drops | DLQ | Lag after | Status |
| --- | ---: | ---: | ---: | --- | --- | ---: | --- |
| `ack-50k` | 1500 | 58,417 | 100% | 0/0/0 | 0 | 0 | pass |

This is a 30 s smoke to check for a regression from the receipt/admission
limits, not a replacement for the full reference run above.

#### Post-P0 hardening smoke (2026-12-03 23:22 UTC)

After the durable sequencing, ACK-by-topic-seq, queue-budget and Agent lifecycle
changes, the lean stack was re-run with
`DURATION=30s WARMUP=5s COOLDOWN=5s SCENARIOS=ack-50k` plus a short P2P
baseline (`300 users @ 1 msg/s/user, 20s, 3s cooldown`). Raw report:
`test/loadtest/reports/perf-gates-20261203-232200/`.

| Scenario | Offered/s | Gateway push/s | ACK | Drops / DLQ | Lag |
| --- | ---: | ---: | ---: | --- | ---: |
| `ack-50k` (1000-member group) | 50,000 | 58,450 | 100% | 0 / 0 | 0 |
| P2P 300 users | 300 msg/s | 2 pushes/msg | 100% after drain | 0 / 0 | 0 |

P2P latency on the same run: ACK P99 23.2 ms, push P99 178.8 ms, receipt P99
190.9 ms. This is a local lab smoke, not a capacity claim or SLA. The P2P
numbers confirm that the per-message Mongo sequence allocation did not cause a
visible regression at this offered rate.

#### Recording a new run

Scenario coverage on the 2026-12-01 profile:

- `push-100k` — `not measured`;
- `ack-100k` — pass on 2026-12-01 and revalidated on 2026-12-03;
- `ack-50k` — pass on 2026-12-01 and revalidated on 2026-12-03.

After a new run, copy the offered rate, expected and actual gateway push/s, sent
count, publish ACK %, P99 latencies, drops, DLQ, lag and pass/fail per scenario
from `summary.json`. Do not copy values from a different host or durability
profile.

Record the run context next to the table:

- host, CPU, memory, storage and kernel;
- Docker CPU limits and the `configs/*.yaml` files used;
- commit SHA and measured duration;
- raw report directory, for example
  `test/loadtest/reports/perf-gates-20261201-002136/`.

## 2. Kafka broker fault drill

The lab topology and app wiring are documented in
`deploy/compose/KAFKA_HA.md`. Short version:

```bash
docker compose -p nonoka-im-kafka-ha -f deploy/compose/kafka-ha.yml up -d

# Start the IM stack pointed at kafka-ha-*:19092 (see KAFKA_HA.md).
# Then, while load is running or with REUSE_LOADTEST=1:
REUSE_LOADTEST=1 \
METRICS_URLS='gw1=http://127.0.0.1:8001/metrics,gw2=http://127.0.0.1:8002/metrics' \
./scripts/fault-kafka.sh
```

The script fails unless:

- the topic has RF=3 and `min.insync.replicas>=2`;
- the loaded topic/group shows activity before the kill;
- the target container is actually down;
- the consumer group reaches `Stable` with lag 0 (and a rebalance is observed
  when `REQUIRE_REBALANCE=1`);
- gateway/msgworker drop and DLQ deltas are zero;
- core publish/push/processed counters increased;
- required `/metrics` endpoints were captured.

The broker kill is a `docker kill` (SIGKILL). The script temporarily suspends
the container restart policy so Docker does not silently bring the broker back
before recovery, then restarts the container and restores the policy.

### Drill status and result record

Drill status: `not measured` — the Kafka HA drill was not run when the tooling
was added.

When it is run, capture these fields from `summary.json` and the `metrics/`
directory:

- date and commit SHA;
- topic, partition count, RF and min ISR;
- consumer group and member count;
- killed broker, and whether a rebalance was observed;
- recovery time to `Stable` with lag 0;
- gateway published (ACK proxy), gateway pushed and msgworker processed deltas;
- gateway push/control/receipt and msgworker push/DLQ drop deltas;
- final pass/fail from `summary.json`.

Raw artifacts: `test/loadtest/reports/fault-kafka-*/summary.json` and
`metrics/`.

Limits: three brokers on one host survive a broker process kill, not a host
loss. A single drill does not prove multi-AZ behavior or disk-loss recovery.

## 3. Mongo P2P inbox write benchmark

`cmd/mongo-bench` isolates the storage shape used by `saveP2P`: one message
becomes two inbox documents in one unordered `InsertMany`, with the production
inbox indexes:

- `inbox_unique` — `(user_id, topic, topic_seq)`, unique;
- `inbox_topic_seq` — `(topic, topic_seq desc)`;
- `inbox_client_msg_id_dedup` — `(user_id, client_msg_id)`, unique partial;
- optional `inbox_topic_time` with `-search-index`.

It creates a `nonoka_mongo_bench_*` database, writes synthetic users/topics,
prints JSON on stdout and drops the database. It never writes real users and
refuses to drop an explicit `-db` name unless it has the benchmark prefix or
`-force-cleanup` is set.

```bash
# 48 and 96 concurrent writers, production majority write concern:
MONGO_URI='mongodb://127.0.0.1:27017/?replicaSet=rs0' \
  go run ./cmd/mongo-bench -writers 48 -duration 30s -write-concern majority \
  -out /tmp/mongo-bench-48.json

MONGO_URI='mongodb://127.0.0.1:27017/?replicaSet=rs0' \
  go run ./cmd/mongo-bench -writers 96 -duration 30s -write-concern majority \
  -out /tmp/mongo-bench-96.json

# Compare the latency/durability trade-off (not a production recommendation):
go run ./cmd/mongo-bench -writers 96 -duration 30s -write-concern majority_jfalse
go run ./cmd/mongo-bench -writers 96 -duration 30s -write-concern w1
```

Flags: `-uri`, `-db`, `-collection`, `-writers`, `-duration`, `-warmup`,
`-write-concern`, `-msg-size`, `-user-base`, `-cleanup`, `-search-index`,
`-max-pool-size`, `-op-timeout`, `-out`. `MONGO_URI` supplies the default URI.
The default pool is `max(100, writers+16)`.

Output fields include `messages_per_sec`, `documents_per_sec`, `errors`,
`error_rate_pct`, and `latency_ms.{p50,p95,p99,p99_9,max,mean}`. Percentiles
are the upper bounds of 2%-wide latency buckets, so they are conservative by at
most 2%; `latency_ms.bucket_relative_error` records this. The process exits
non-zero on write errors, an interrupted run, or a failed cleanup.

## Measured results (2026-12-01): batch protocol + ordered lanes

The 2026-11-30 runs above were taken before the protocol/fan-out rewrite and
were limited by per-message WebSocket frames, a single delivery lane and a
CPU-starved Kafka broker. The rebuild below uses:

- Same host, 12 vCPU.
- `make demo-perf` topology (2 gateways, 3 msgworkers, nginx, 3-node MongoDB
  `rs0` with majority, PostgreSQL, Redis, Kafka 12 partitions, `acks=all`), plus
  the scale config (`search.backend=mongo` enabled).
- 2 CPU gateways, 2 CPU msgworkers, 4 CPU Kafka, 1.5 CPU MongoDB, 1 CPU nginx.
- `CMD_NOTIFY_BATCH` / `CMD_ACK_BATCH`, 32-message group batches, 4 ordered
  delivery lanes for a 1000-member group, conversation summaries flushed as one
  array UPSERT per second.
- 30 s measured window, 5 s warmup, 10 s cooldown, eight load-generator shards,
  cached tokens and one reused 1000-member group.

| Scenario | Sent | Publish ACK | Gateway push/s | Push P99 | ACK P99 | Receipt P99 | Drops/DLQ | Lag |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| `ack-50k` | 1500/1500 | 100% | 58,450 | 691 ms | 664 ms | 820 ms | 0 / 0 | 0 |
| `ack-100k` | 3000/3000 | 100% | 116,897 | 1059 ms | 860 ms | 1185 ms | 0 / 0 | 0 |

Both scenarios passed every gate (scheduled fan-out, publish ACK, active users,
gateway push delta, msgworker processed, zero drops/DLQ, lag 0). The client-side
`total_pushed` is intentionally partial in group mode (each shard counts only
its own `client_msg_id`s); gateway metrics are the fan-out source of truth.

Cgroup `cpu.stat` after the run:

- Kafka: 141 throttled periods / 13.4 s total (previous run: ~3951 / 376 s).
- Both gateways and the hot msgworker: 0 throttled periods.
- nginx (1 CPU): 809 throttled periods / 112.8 s. This is the next headroom
  item; the gate still passed with Push P99 ~1.06 s.

Raw reports: `test/loadtest/reports/perf-gates-20261201-002136/`.

A run with gateways limited to 1.5 CPU (Go `GOMAXPROCS=1`) still reported
116.9k push/s but Push P99 was ~22.5 s, while nginx was at 100% of a 0.5 CPU
quota. That run showed the gate's throughput metric alone is not sufficient:
resource headroom must be checked with P99 and cgroup throttle data.

### Mongo result status

Mongo write benchmark on the 2026-12-01 profile: `not measured`. The latest
measured majority numbers are the 2026-11-30 runs below; re-run the commands
above before comparing a different host or durability profile.

Record MongoDB version, replica-set topology, journal commit interval, storage
type, CPU quota and whether the load generator shared the host.

## Measured results (2026-11-30)

Environment: one 12 vCPU / 15 GiB host running the scale stack: nginx :18000,
two gateways, three msgworkers, 3-node MongoDB `rs0` with `write_concern:
majority`, PostgreSQL, OpenFGA, Meilisearch and Kafka (12 partitions, single
broker `acks=all`). The load generators shared the same host. This is the
production-durability topology, not the earlier `w1`/`acks=one` ceiling run.

| Scenario | Offered | Sent | Publish ACK | Send receipts | Push P99 | Result |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Group 100 × 1 msg/s, auto-ACK (~10k push/s) | 100 msg/s | 3000/3000 | 3000 (100%) | 3000 (100%) | 652 ms | **pass** |
| Group 1000 × 0.05 msg/s, auto-ACK (~50k push/s) | 50 msg/s | 3000/3000 | 49.2% | 62.9% | 43.0 s | **fail** |
| Group 1000 × 0.1 msg/s, no auto-ACK (target 100k push/s) | 100 msg/s | 12000/12000 | 0% in window | 22.4% | 117 s | **fail** |

All runs had zero gateway push/control/receipt drops and zero msgworker push
drops/DLQ. Kafka lag returned to 0 after draining. The failures are therefore
backlog/latency failures, not silent loss.

Observed bottleneck for the 1000-member runs:

- The msgworker consumed 8,447 of 12,000 messages during the 120 s window
  (~70 msg/s) while the generator offered 100 msg/s.
- Conversation summary flushes for the 1000-member topic averaged ~309 ms per
  1000-row flush; the coalescer ran on the same msgworker CPU as persistence
  and push dispatch.
- The hot group is one Kafka key and one push shard. Gateway-internal fan-out
  remained fast (gateway push enqueue average well below 1 ms), but the
  msgworker→gateway batch calls and per-member conversation writes could not
  sustain the offered rate on the shared host.
- A bounded group-batch fill window was prototyped to increase batch size; it
  did **not** improve the 50k gate and was reverted rather than shipping an
  unmeasured latency trade-off.

Mongo P2P inbox write benchmark (same 3-node majority topology, temporary
database, 15 s per run):

| Writers | Messages/s | Documents/s | P50 | P95 | P99 | Errors |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 48 | 287.9 | 575.7 | 161 ms | 304 ms | 489 ms | 0 |
| 96 | 342.5 | 684.9 | 287 ms | 489 ms | 713 ms | 0 |

These numbers confirm that P2P majority+journal writes remain a hard capacity
point on this host; adding writer concurrency above 48 mostly increases queueing
latency rather than throughput.

Recommended next steps, in order:

1. Remove the O(group-members) PostgreSQL conversation write from the per-message
   path (topic-level summary + lazy per-user unread/read watermark), or shard
   that fan-out independently.
2. Add hot-group delivery lanes or protocol-level notify batching so one topic
   is not serialized through one push shard and per-user frame writes.
3. Move P2P durability to a dedicated MongoDB replica set/shard and re-run the
   48/96 benchmark before claiming higher P2P rates.
4. Re-run the 100k push and 100k ACK gates on that topology; compare against the
   earlier `w1`/relaxed-durability ceiling rather than mixing the two.

## Verification performed when adding the tooling

The scale stack was started for the measurements above; the Kafka HA drill was
not run. Static checks:

```bash
go build ./cmd/mongo-bench
bash -n scripts/fault-kafka.sh scripts/perf-gates.sh scripts/lib/benchlib.sh
docker compose -f deploy/compose/kafka-ha.yml config --quiet
DRY_RUN=1 ./scripts/fault-kafka.sh
DRY_RUN=1 ./scripts/perf-gates.sh
```

Lean stack / profiling change (2026-11-30):

```bash
bash -n scripts/perf-gates.sh scripts/lib/benchlib.sh
DRY_RUN=1 ./scripts/perf-gates.sh
DRY_RUN=1 PROFILE=1 ./scripts/perf-gates.sh
docker compose -f docker-compose.scale.yml config --quiet
docker compose -f docker-compose.scale.yml --profile pgbouncer config --quiet
make -n demo-perf
```

`make -n demo-perf` was inspected to confirm the only explicit services are
`migrate gateway-1 gateway-2 msgworker nginx` (plus `--scale msgworker`), and
`docker compose config` confirmed `/data/conf/config.perf.yaml` plus the lean
CPU limits. The dependency closure computed from
`docker compose config --format json` contains those services plus PostgreSQL,
Redis, the three Mongo nodes, Kafka, OpenFGA and their init one-shots, with no
web/agent/bot worker, Meilisearch or Jaeger. No containers were started
for this validation.

## 2026-11-30 follow-up: 30 s ACK gates with a 1 s conversation flush

The 1000-member hot-group gate was re-run on the same scale stack after
increasing `msgworker.conversation_flush_interval` from 100 ms to 1 s (the
change was reverted after the run because it did not make the gate pass).
Duration was 30 s, warmup 5 s, cooldown 10 s, eight generator shards, two
gateways with 2 CPU each and three msgworkers.

| Scenario | Sent | Publish ACK | Push delta / expected | Result |
| --- | ---: | ---: | ---: | --- |
| `ack-100k` | 2999 | 1.367% | 1.17M / 3.00M (39%) | fail |
| `ack-50k` | 1500 | 36.4% | 1.09M / 1.50M (73%) | fail |

Both runs had zero gateway push/control/receipt drops, zero msgworker
push/DLQ drops, and Kafka lag returned to 0 (the Kafka CLI discovery was
unreliable, so the lag gate was skipped for the 50k run). Push latency was
already tens of seconds in the 100k run, so this is a backlog/shape limit, not
silent loss. Slowing conversation flushes alone does not make the 100k/50k ACK
gates pass; removing the O(members) per-message conversation-summary write
and/or adding a hot-group delivery/protocol lane remains the next step.

The follow-up run isolated the primary blocker more precisely:

- All traffic still landed on **one Kafka partition and one msgworker**
  (`msgworker-3`); the other two msgworkers stayed at zero. A single hot topic
  is one ordered consumer lane no matter how many replicas exist.
- Push delivery plateaued at roughly **27–30k pushes/s** in both runs. Client
  P99 was 35–40 s, approximately the measured+cooldown window; shard push
  counters continued to rise during cooldown. That is a queued backlog, not
  frame loss.
- The two gateways split pushes evenly (49.9/50.1% and 50.4/49.6%) and their
  server-side enqueue P99 stayed around 3 ms with zero drops. The generator had
  zero deficit and 17–32 ms scheduler P99. Neither gateway nor generator was the
  throughput limiter for the hot group.
- The single Kafka broker was CPU-throttled heavily during the run (about
  3,951 throttled cgroup periods / ~376 s total versus ~0.5 s for each
  gateway). About 95% of publishes in `ack-100k` and 57% in `ack-50k` failed
  with `write to kafka: context deadline exceeded`; successful publish latency
  averaged 2.4–3.4 s. The 2-CPU broker limit is a second independent bottleneck.
- A 1 s conversation flush interval was not sufficient to pass the gate and was
  reverted; flushes still cost ~0.4–0.5 s each and add CPU on the same hot
  worker.

So the 100k/50k gates fail on **hot-group fan-out shape plus a resource-limited
single Kafka broker**, not on ACK receipt amplification. A real fix needs one
of: split a hot group into ordered delivery lanes, protocol-level notify
batching, or a dedicated/HA Kafka broker and a larger msgworker CPU budget.
