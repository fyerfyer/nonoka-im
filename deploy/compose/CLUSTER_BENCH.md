# Cluster benchmark stack

`deploy/compose/cluster.yml` is a self-contained, throw-away benchmark stack for the existing WebSocket load generator. It adds Redis Cluster and a three-worker msgworker fleet on top of the same infrastructure the scale demo uses, while leaving the demo and integration-test compose topologies untouched.

The repository-root `docker-compose.cluster.yml` is a thin `include:` wrapper that pins the same `nonoka-im-cluster` project name and reads the root `.env`; `make demo-cluster` uses it. Commands below use the topology file directly. When invoked from the repository root it reads `.env` from `deploy/compose/` instead, so pass overrides on the command line or use the root wrapper if you keep secrets in the root `.env`.

```
                         host :18000
                              |
                           nginx
                         /       \
                  gateway-1     gateway-2
                    :8001         :8002
                         \       /
                          Kafka (12 partitions)
                              |
                  msgworker-1/2/3 (one group)
                    /         |         \
                 Redis     MongoDB     PostgreSQL
               Cluster    3-node RS     + OpenFGA
```

## Services and host ports

| Service                        | Role                                              | Host port |
| ------------------------------ | ------------------------------------------------- | --------- |
| `nginx`                        | HTTP + WebSocket load balancer over both gateways | `18000`   |
| `gateway-1`                    | Gateway node 1                                    | `8001`    |
| `gateway-2`                    | Gateway node 2                                    | `8002`    |
| `msgworker-1/2/3`              | Kafka consumer group `msgworker-group`            | internal  |
| `kafka` + `zookeeper`          | 12-partition `im-messages` / `im-messages-dlq`    | internal  |
| `redis-1..6`                   | Redis Cluster, 3 masters + 3 replicas             | internal  |
| `mongo-1/2/3`                  | `rs0` replica set, unsharded collections          | internal  |
| `postgres`                     | IM database                                       | internal  |
| `openfga` + `openfga-postgres` | authorization service and its database            | internal  |

Web, agent-worker, bot-worker, Meilisearch and Jaeger are intentionally omitted. The load test only needs auth, IM, Kafka, MongoDB, Redis and OpenFGA.

## Start and stop

```bash
# First run compiles the root Dockerfile once and tags nonoka-im-cluster:local.
# gateway-2 and the msgworkers reuse that image.
docker compose -f deploy/compose/cluster.yml up -d --build

docker compose -f deploy/compose/cluster.yml ps
docker compose -f deploy/compose/cluster.yml down -v
```

`down -v` removes the benchmark containers, network and all volumes. The project name is pinned to `nonoka-im-cluster`, so these operations never touch the `nonoka-im-demo`, `nonoka-im-scale` or `nonoka-im-test` projects.

## Validate

```bash
docker compose -f deploy/compose/cluster.yml config --quiet

# Redis Cluster: expect cluster_state:ok, cluster_known_nodes:6, cluster_size:3
docker exec nonoka-im-cluster-redis-1-1 redis-cli cluster info |
  grep -E 'cluster_state|cluster_known_nodes|cluster_size'

# MongoDB: one PRIMARY and two SECONDARY members
docker exec nonoka-im-cluster-mongo-1-1 mongosh --quiet \
  --eval 'rs.status().members.map(m => m.name + " " + m.stateStr)'

# Kafka: partition count must be 12
docker exec nonoka-im-cluster-kafka-1 kafka-topics \
  --bootstrap-server localhost:19092 --describe --topic im-messages | head -1

curl -fsS http://127.0.0.1:18000/nginx-health
```

A short end-to-end smoke test (after `make loadtest`):

```bash
./bin/loadtest -users 100 -setup-only -setup-concurrency 5 \
  -tokens-out /tmp/nonoka-tokens-100.csv \
  -base-url http://127.0.0.1:18000

./bin/loadtest -users 100 -msg-rate 1 -duration 60s -warmup 5s -cooldown 10s \
  -tokens-file /tmp/nonoka-tokens-100.csv \
  -base-url http://127.0.0.1:18000 \
  -gateways ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws
```

Passing `-ws-url ws://127.0.0.1:18000/ws` instead of `-gateways` exercises the nginx WebSocket path. The load test's own configuration is unchanged.

`scripts/bench-cluster.sh` is compatible with this stack: it discovers the `gateway-*` and `msgworker-*` containers by name, reads msgworker `/metrics` via `docker exec :9001`, uses the `msgworker-group` consumer group and defaults to `http://127.0.0.1:18000` / `ws://127.0.0.1:18000/ws`.

Use `SCENARIOS` for a focused run instead of the full matrix, and `REQUIRE_LAG_ZERO=1` to fail fast if a previous run has not drained:

```bash
SCENARIOS=p2p-300u-rate2 USERS=300 REQUIRE_LAG_ZERO=1 \
  ./scripts/bench-cluster.sh

# The default matrix (p2p-1000, p2p-300, group-100) is aggressive for this
# stack; see the measured results below.
./scripts/bench-cluster.sh
```

## Configuration

The gateways and msgworkers mount `configs/config.cluster.yaml` as `/data/conf/config.cluster.yaml`. It is deliberately separate from `config.scale.yaml`:

- `data.redis.mode: cluster` with all six service names as seeds.
- `data.mongodb.uri` uses the three replica-set members and `write_concern: majority`, so the benchmark includes durable-write cost.
- PostgreSQL pool: `max_open_conns: 50`, `max_idle_conns: 10` per process.
- HTTP/gRPC timeout 30s.
- Auth rate limits are raised to 100000/min so a 1000-user setup phase sharing one source IP is not throttled.
- Kafka: 12 partitions, group `msgworker-group`, `acks=all`, lz4.
- msgworker: 16 persistence workers per instance, mailbox 256, one group fan-out bucket, conversation settings matching `config.scale.yaml`. A single hot group is already ordered by its push shard; splitting one message's recipients across N buckets does not divide the message rate and multiplies gRPC calls by N. See the measured results below.
- Message search is disabled (no Meilisearch in this stack).
- Gateway discovery advertises `ws://127.0.0.1:8001/ws` / `ws://127.0.0.1:8002/ws` and gRPC `gateway-1:9002` / `gateway-2:9002`.
- The per-connection WebSocket publish limit is raised to 1000 msg/s (burst 10000) so a high-rate run does not measure the default 10 msg/s limiter.

## Redis Cluster design

The stack uses the official `redis:7-alpine` image plus a one-shot `redis-cluster-init` service, not the Bitnami cluster image. This keeps the benchmark runnable from the images already used by the repo and avoids relying on Bitnami's registry/image lifecycle.

- Six nodes use fixed addresses `172.31.250.11`–`172.31.250.16` on the dedicated `nonoka-cluster` bridge network (subnet `172.31.250.0/24`).
- Each node starts with `--cluster-announce-ip` set to its fixed address, so go-redis can follow MOVED/ASK redirects without cluster-bus DNS lookups.
- Client seeds are the stable service names `redis-1:6379` … `redis-6:6379`.
- `deploy/compose/redis-cluster/init-cluster.sh` waits for all six nodes, runs `redis-cli --cluster create ... --cluster-replicas 1 --cluster-yes`, waits for `cluster_state:ok`, and exits without changing an existing cluster on restart.

If `172.31.250.0/24` conflicts with another network on the host, change the subnet, the six `ipv4_address` values, the six `REDIS_ANNOUNCE_IP` values and `REDIS_NODES` in `redis-cluster-init` together.

## Kafka topic bootstrap

The cluster stack uses the shared `deploy/compose/kafka/init-topics.sh` with `KAFKA_TOPICS`, `KAFKA_IM_PARTITIONS`, `KAFKA_AGENT_EVENT_PARTITIONS` and `KAFKA_MIN_INSYNC_REPLICAS` set by the `kafka-init` service. The script creates or grows partitions with `kafka-topics` and applies topic configs with `kafka-configs`; Kafka 3.x rejects `kafka-topics --alter --config`. It is idempotent and runs before the gateways start.

## OpenFGA readiness

The OpenFGA image is distroless (no shell or wget), so the compose file adds a one-shot `openfga-ready` busybox container that polls `/healthz`. Both gateways wait for it. `gateway-2` also depends on `gateway-1` being healthy so only one gateway performs the `OPENFGA_AUTO_BOOTSTRAP` store/model creation; the second reuses the existing store.

## Resource budget

Limits are **ceilings, not reservations**, sized for one 12 vCPU / 16 GiB host. The load generator runs outside Docker, and not every service is busy at once. MongoDB and the msgworkers get the largest allocations because they drive the durable write path. Per-container CPU quotas throttle even when the host looks idle, so MongoDB is allowed 3 CPUs per member by default. All values are overridable without editing the file:

```bash
CLUSTER_MSGWORKER_CPUS=1.5 CLUSTER_MSGWORKER_MEMORY=1g \
  docker compose -f deploy/compose/cluster.yml up -d
```

| Component          | Per instance       | Instances |
| ------------------ | ------------------ | --------- |
| gateway            | 1 CPU / 768 MiB    | 2         |
| msgworker          | 1 CPU / 800 MiB    | 3         |
| Kafka              | 1.5 CPU / 2 GiB    | 1         |
| Zookeeper          | 0.25 CPU / 384 MiB | 1         |
| PostgreSQL         | 1.5 CPU / 2 GiB    | 1         |
| OpenFGA            | 0.5 CPU / 512 MiB  | 1         |
| OpenFGA PostgreSQL | 0.25 CPU / 256 MiB | 1         |
| MongoDB            | 3 CPU / 768 MiB    | 3         |
| Redis              | 0.2 CPU / 256 MiB  | 6         |
| nginx              | 0.25 CPU / 256 MiB | 1         |

MongoDB uses a 0.25 GiB WiredTiger cache per member and `--journalCommitInterval 20` (default 100). A majority write waits for the next journal group commit, so 100 ms of every write is spent waiting even when the insert itself costs ~1 ms. 20 ms keeps majority+journal durability and trades more fsyncs for lower per-message latency. Override with `CLUSTER_MONGO_JOURNAL_COMMIT_MS`.

Kafka uses a 1 GiB heap. Actual idle usage is much lower, but Kafka and MongoDB deliberately use page cache under load. Reduce `CLUSTER_KAFKA_MEMORY` / `CLUSTER_MONGO_MEMORY` first if the host also runs other workloads.

## Measured results (2026-11-28)

Production durability: MongoDB `majority` + journal, Kafka `acks=all`, `async=false`. 原始 run 为本地证据，不随仓库提交；当时的目录为 `test/loadtest/reports/cluster-final/`，curated 结果见 [2026-11-im-baseline.md](../../docs/benchmarks/reports/2026-11-im-baseline.md)。

| Scenario                            | Offered | ACK P99 | Push P99 | Delivery                         |
| ----------------------------------- | ------: | ------: | -------: | -------------------------------- |
| P2P 300 × 1 msg/s                   |   286/s |  282 ms |   606 ms | 100%                             |
| Group 100 × 1 msg/s (~9.5k push/s)  |    95/s |  129 ms |   1.09 s | 100%                             |
| Group 100 × 2 msg/s (~19.9k push/s) |   199/s |  293 ms |   7.21 s | 90% receipts after drain         |
| P2P 1000 × 1 msg/s                  |   950/s |  704 ms |   13.8 s | receipts 85% in 5 s              |
| Group 1000 × 0.05 msg/s             |   6.6/s | 5689 ms |   7.48 s | 100% ACK of 132 sends, 132k push |

These are single-host lab numbers on a shared desktop that also ran a browser and IDE; they are not a capacity plan. The P2P knee is the MongoDB write path: each message writes two inbox documents with four secondary indexes and waits for a majority journal commit. At ~950 msg/s offered the consumer persists ~500/s and the push latency is the backlog.

Group persistence is now batched: the keyed dispatcher drains up to `msgworker.group_batch_size` same-topic messages into one `Store.SaveGroupBatch` InsertMany. At 199 msg/s the logs show batches of 16 taking 11–37 ms and Kafka lag stays at 0. Without batching the 100-member/1 msg/s push P99 was 5.97 s; with batching it was 1.09 s.

The remaining 100-member/2 msg/s delay is the push fan-out. The 1000-member row is not a clean 50 msg/s test: at 0.05 msg/s/user over 20 s each client sends once, and gateway backpressure limited the effective rate. The control lane restored ACK reliability, but the gateway WebSocket fan-out is the capacity limit. Next options are `CMD_NOTIFY_BATCH`, an internal msgworker→gateway batch-push RPC, or more gateway instances/CPU. See the main performance report for the full analysis.

## Caveats

- Single Kafka broker with replication factor 1. Broker or host failure loses the stack; that is intentional for a repeatable single-host benchmark.
- MongoDB collections remain unsharded. Three members survive a container failure, not a host failure.
- Redis replicas are for read/failover topology coverage, not host-level HA.
- All three infrastructure services and all six Redis nodes share this host; CPU and memory limits are what keep them from starving one another.
- The stack publishes only `18000`, `8001` and `8002`. PostgreSQL, MongoDB, Kafka, Redis and OpenFGA are reachable only on the compose network.
- `down -v` is destructive by design: every benchmark run starts from empty Kafka, MongoDB, PostgreSQL, OpenFGA and Redis volumes.
