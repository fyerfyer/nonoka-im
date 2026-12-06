# Kafka 3-broker HA fault-drill lab

`deploy/compose/kafka-ha.yml` is a throw-away, single-host Kafka cluster used only by `scripts/fault-kafka.sh`. It is intentionally **not** included by `demo.yml`, `scale.yml`, `cluster.yml` or the default demo targets.

It exercises broker loss, leader election, producer retries and consumer-group rebalancing. Three brokers on one host do not survive host loss and are not a production sizing reference.

## Topology

| Service      | Host listener     | Container listeners                  | Role                |
| ------------ | ----------------- | ------------------------------------ | ------------------- |
| `kafka-ha-1` | `127.0.0.1:39092` | `19092` internal, `39093` controller | broker + controller |
| `kafka-ha-2` | `127.0.0.1:39093` | `19092` internal, `39093` controller | broker + controller |
| `kafka-ha-3` | `127.0.0.1:39094` | `19092` internal, `39093` controller | broker + controller |

- KRaft combined mode, cluster ID pinned in the compose file.
- Default replication factor `3`, `min.insync.replicas=2`, unclean leader election left at the Kafka default (`false`).
- `kafka-ha-init` creates `im-messages`, `im-messages-dlq`, `agent-events`, `agent-events-dlq` and `kafka-fault-drill` with RF=3 and min ISR=2. IM topics default to 12 partitions and `agent-events*` to 64. Override the list/partitions with `KAFKA_HA_TOPICS`, `KAFKA_HA_PARTITIONS` and `KAFKA_HA_AGENT_EVENT_PARTITIONS`.
- Broker log directories are container-local on purpose. `docker kill` + `docker start` keeps the data; `docker compose down` discards the lab.

## Start and validate

```bash
docker compose -p nonoka-im-kafka-ha -f deploy/compose/kafka-ha.yml up -d
docker compose -p nonoka-im-kafka-ha -f deploy/compose/kafka-ha.yml ps

docker exec nonoka_kafka_ha_3 kafka-topics \
  --bootstrap-server kafka-ha-1:19092,kafka-ha-2:19092,kafka-ha-3:19092 \
  --describe --topic im-messages | head -n 1
# expect: PartitionCount: 12  ReplicationFactor: 3  Configs: ...min.insync.replicas=2

docker exec nonoka_kafka_ha_3 kafka-broker-api-versions \
  --bootstrap-server kafka-ha-2:19092 | grep -c 'id:'
# expect: 3
```

Stop and remove the lab (does not touch the demo/scale projects):

```bash
docker compose -p nonoka-im-kafka-ha -f deploy/compose/kafka-ha.yml down
```

## Point the IM stack at the lab

### Option A: application processes on the host

The brokers publish loopback listeners on `39092`–`39094`, so a gateway and msgworker started outside Docker can use the HA cluster directly:

```bash
export KAFKA_BROKERS=127.0.0.1:39092,127.0.0.1:39093,127.0.0.1:39094
export KAFKA_TOPIC=im-messages
# Start PostgreSQL, Redis, MongoDB and OpenFGA separately, then:
go run ./cmd/nonoka-im -conf configs/config.test.yaml
go run ./cmd/msgworker -conf configs/config.test.yaml
```

`KAFKA_BROKERS` is an existing runtime override in both processes. The rest of the test config still points at the integration-test ports (`5433`, `6381`, `27018`); adjust the config or environment to match your infrastructure. The HA lab is independent of the test stack's own Kafka on `9093`.

### Option B: scale compose containers

Containers cannot reach the host's `127.0.0.1` listeners. Put the gateway and msgworker on the lab network and use the internal listener. Example override (`/tmp/kafka-ha-scale.override.yml`):

```yaml
services:
  gateway-1:
    environment:
      KAFKA_BROKERS: kafka-ha-1:19092,kafka-ha-2:19092,kafka-ha-3:19092
    networks:
      nonoka: {}
      kafka-ha: {}
  gateway-2:
    environment:
      KAFKA_BROKERS: kafka-ha-1:19092,kafka-ha-2:19092,kafka-ha-3:19092
    networks:
      nonoka: {}
      kafka-ha: {}
  msgworker:
    environment:
      KAFKA_BROKERS: kafka-ha-1:19092,kafka-ha-2:19092,kafka-ha-3:19092
      KAFKA_REPLICATION_FACTOR: "3"
    networks:
      nonoka: {}
      kafka-ha: {}

networks:
  kafka-ha:
    external: true
    name: nonoka-im-kafka-ha_kafka-ha
```

Start the lab first, then the scale stack with the override:

```bash
docker compose -p nonoka-im-kafka-ha -f deploy/compose/kafka-ha.yml up -d
docker compose -f docker-compose.scale.yml -f /tmp/kafka-ha-scale.override.yml up -d
```

The scale topology's own single-broker `kafka` and `kafka-init` still start and are unused by the gateway/msgworker override. They are harmless for the drill but consume resources; stop them if the host is tight:

```bash
docker compose -f docker-compose.scale.yml stop kafka zookeeper
```

Do not stop `kafka-init` before the app `depends_on` conditions have completed on a fresh `up`; stop them only after the stack is healthy.

## Run the fault drill

The script starts (or reuses) a group load test, kills one broker, waits for the consumer group to return to `Stable` with lag 0, then checks gateway/msgworker metrics before and after:

```bash
./scripts/fault-kafka.sh

# Explicit dual-gateway metrics, longer settle, kill broker 1:
TARGET_SERVICE=kafka-ha-1 \
GATEWAYS='ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws' \
METRICS_URLS='gw1=http://127.0.0.1:8001/metrics,gw2=http://127.0.0.1:8002/metrics' \
./scripts/fault-kafka.sh

# Reuse an already running load generator:
REUSE_LOADTEST=1 ./scripts/fault-kafka.sh
```

Outputs go to `test/loadtest/reports/fault-kafka-<timestamp>/` (local evidence, not committed):

- `summary.json` and `summary.md` — gates, group state, metric deltas, failures;
- `metrics/before/*.prom`, `metrics/after/*.prom` — raw Prometheus snapshots;
- `loadtest.log` — load-generator output when the script started it.

The script exits non-zero when the topic is not RF=3/min ISR=2, the broker did not go down, no load activity was observed, the group did not become Stable with lag 0, a gateway/msgworker drop or DLQ counter increased, or required /metrics endpoints are missing. `RESTART_BROKER=1` (default) restarts the killed container after the measurements.

The script temporarily sets the target container's Docker restart policy to `no` so the kill is not undone by `restart: unless-stopped`, then restores the original policy after restarting it. A failed run still goes through the EXIT trap and attempts the same restart.

## External 3-broker clusters

The drill can target a cluster outside this compose file as long as the broker containers and a Kafka CLI container are reachable through Docker:

```bash
KAFKA_BOOTSTRAP='broker-1.kafka:9092,broker-2.kafka:9092,broker-3.kafka:9092' \
KAFKA_ADMIN_CONTAINER='kafka-cli-client' \
TARGET_CONTAINER='broker-2-container-id' \
TARGET_SERVICE='broker-2' \
TOPIC='im-messages' GROUP='msgworker-group' \
REUSE_LOADTEST=1 \
./scripts/fault-kafka.sh
```

`KAFKA_ADMIN_CONTAINER` only needs the Kafka CLI scripts (the image used by this repo has them at `/opt/kafka/bin`). `TARGET_CONTAINER` must be the actual container to `docker kill`; `KAFKA_BOOTSTRAP` must resolve from inside that CLI container, not from the host. Use `KAFKA_CLI_PREFIX=""` if the CLI is installed on the host instead of inside a container (the kill still uses Docker).

For a managed Kafka service where you cannot kill a broker process, use the provider's fault injection / broker replacement control and run `./scripts/perf-gates.sh` for the load gates. `fault-kafka.sh` deliberately does not pretend to inject a fault it cannot perform.

## Cost and safety

- Three JVMs plus Kafka page cache: allow roughly 3 × (0.5–1 vCPU, 1–2 GiB) on a lab host, more if the topic backlog is large.
- The compose file binds host ports on `127.0.0.1` only.
- The lab has no named volumes; `down` deletes broker data. It never mounts the IM PostgreSQL/MongoDB data directories.
- `scripts/fault-kafka.sh` uses the existing `msgworker-group` consumer group. Do not run it against a production cluster during a release.
