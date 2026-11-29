# Nonoka IM — P2P / Group scale baseline and P1/P2 results

> Date: 2026-11-28  
> Branch: `feat/perf-scale`  
> Environment: 12 vCPU / 16 GB, all services on one host: 1 Gateway + 1 MsgWorker, PostgreSQL 15, Redis 7, MongoDB 7 single-node replica set, Kafka 3.8.1 (6 partitions), OpenFGA.
> Tool: `test/loadtest` with `-setup-only` tokens so bcrypt/registration CPU does not contaminate the measured window.

These are single-host lab numbers. The relative changes and the bottleneck locations are the useful part; production capacity depends on CPU, disk, network and replica-set topology.

> **Durability note.** The single-host tables in this section use
> `configs/loadtest/config.yaml`: MongoDB `write_concern: w1`, Kafka
> `required_acks: one`, `async: true`. They measure the ceiling of the
> application and transport path, not the production durability defaults.
> The cluster section below repeats the benchmark with MongoDB
> `majority` + journal and Kafka `acks=all`, `async=false`.

## Baseline (before P1/P2)

| Scenario | Throughput | ACK P99 | Push/Receipt P99 | Completion | Kafka lag after |
|---|---:|---:|---:|---|---:|
| P2P 100 × 1 msg/s | 97/s | 5.9 ms | 225 / 234 ms | 100% | 0 |
| P2P 300 × 2 msg/s | 600/s | 16.9 ms | 477 / 486 ms | 100% | 0 |
| P2P 1000 × 1 msg/s | 954/s | 58 ms | **22.9 s** | receipts 2505/19079 | 11112 |
| Group 100 × 1 msg/s (~10k push/s) | 98/s | 5.9 ms | **2.5 s** | 100% | 0 |

The key profile findings were:

- The Kafka consumer mapped `partition → worker`, so 6 partitions meant only 6 active handlers regardless of `workerCount`.
- Every message did several sequential storage round-trips: Mongo duplicate pre-read, a P2P Mongo transaction, Redis sender-cache write, and a synchronous PostgreSQL conversation UPSERT.
- A group message UPSERTed one `conversations` row per member on the consume path. For 100 members at 100 msg/s that is 10k rows/s; it accounted for ~31% of MsgWorker CPU and ~16% of wall time.
- Push was one ordered shard per topic, so a hot group serialized the whole fan-out behind one worker.

## After P1/P2

| Scenario | Throughput | ACK P99 | Push/Receipt P99 | Completion | Kafka lag after |
|---|---:|---:|---:|---|---:|
| P2P 100 × 1 msg/s | 92/s | 4.1 ms | 66 / 68 ms | 100% | 0 |
| P2P 300 × 2 msg/s | 590/s | 22 ms | 127 / 132 ms | 100% | 0 |
| P2P 1000 × 1 msg/s | 954/s | 85 ms | **218 / 221 ms** | 100% after 5 s drain | 0 |
| Group 100 × 2 msg/s (~19.5k push/s) | 195/s | 5.7 ms | **219 / 205 ms** | 100% | 0 |
| Group 500 × 0.1 msg/s (~20k push/s), warm | 41/s | 307 ms | 1.89 / 1.17 s | 100% after drain | 0 |

Notes:

- The P2P 1000 result uses 1000 pre-created tokens and `-cooldown 5s`; all 19077 receipts completed and Kafka lag returned to 0.
- The 500-member group test is limited by the single-host load generator and OpenFGA cold checks for 500 distinct senders. Gateway push metrics show no drops and `kafka_lag=0`; per-message push work itself stayed in the microsecond range.
- A 1000-member group at 50 msg/s was not included in this run; it needs either multiple load-generator processes or the optional gateway-side group fan-out/batched WebSocket frame described in the scale plan.

## Main changes in this round

1. **Keyed worker pool in the Kafka consumer** (`internal/kafka/dispatcher.go`, `commit.go`):
   - Per-topic mailboxes preserve ordering; a shared worker pool removes the partition-count ceiling.
   - Per-partition low-watermark commits: later offsets never commit past an unfinished earlier offset.
   - Bounded in-flight budget applies backpressure to `FetchMessage`.
2. **Async conversation coalescer** (`internal/im/app/conversation_coalescer.go`, `internal/data/im/conversation.go`):
   - One bounded flush per topic every 100 ms instead of a synchronous UPSERT per message.
   - Unread is incremented by the actual coalesced message count; sequence gaps from range allocation do not inflate the badge. Replayed/older messages cannot regress the cursor.
   - Added `(user_id, updated_at DESC)` for the conversation list query.
3. **P2P write path** (`internal/im/storage/mongo/write.go`, `outbox.go`):
   - Removed the Mongo transaction for human-to-human P2P; one unordered `InsertMany` is the happy path.
   - Duplicate/partial writes repair through `client_msg_id` and reuse the canonical `msg_id/topic_seq`.
   - Kept the transaction only when a message and agent outbox row must be atomic.
   - Removed the per-message Redis sender-cache write; the read fallback remains.
4. **Group push fan-out** (`internal/im/app/push_service.go`):
   - Recipients are split into 16 ordered buckets; each bucket has its own worker and queue.
   - Per-user order is preserved because a topic's messages are enqueued in sequence and a user always maps to one bucket.
   - Full buckets drop the push (durable message remains pullable) instead of blocking every topic on the push shard.
5. **Gateway backpressure** (`internal/gateway/manager.go`):
   - Broadcast sends are non-blocking; a slow client drops its notification instead of stalling other users.
   - Dropped frames are counted with `nonoka_msgworker_push_dropped_total`.
6. **Operational fixes**:
   - MsgWorker now receives `INTERNAL_PUSH_TOKEN` in demo/scale compose.
   - Load/test configs use Mongo `directConnection=true`.
   - Consumer readiness works on an idle topic.
   - `KAFKA_ENSURE_TOPICS` / `KAFKA_STRICT_PARTITIONS` create or validate topic shape.
   - pprof can require `OBSERVABILITY_PPROF_TOKEN` or be disabled.
   - PostgreSQL per-process pools lowered to a connection budget that fits the shared `max_connections`.

## Cluster validation with production durability (2026-11-28)

The single-host numbers above use `configs/loadtest/config.yaml`, which is the
**relaxed-durability ceiling**: MongoDB `write_concern: w1`, Kafka
`required_acks: one`, `async: true`. The demo, scale and cluster configs use
the production defaults: MongoDB `majority`, Kafka `acks=all`, `async=false`.
The two sets of numbers answer different questions and should not be compared
directly.

The cluster stack (`docker-compose.cluster.yml`) was run as:

- 2 gateways behind nginx (`:18000`), 3 msgworkers in `msgworker-group`;
- Redis Cluster 3 masters + 3 replicas;
- MongoDB 3-node `rs0` replica set with majority + journaled commits
  (`--journalCommitInterval 20`);
- Kafka 12 partitions, single broker, `acks=all`;
- PostgreSQL + OpenFGA for auth/conversation state;
- one shared 12 vCPU / 16 GiB host also running a desktop/IDE.

Raw reports: `test/loadtest/reports/cluster-final/`.

| Scenario | Offered | ACK P99 | Push P99 | Delivery | Result |
|---|---:|---:|---:|---|---|
| P2P 300 × 1 msg/s | 286/s | 282 ms | **606 ms** | 100% push, 100% receipt | healthy |
| Group 100 × 1 msg/s (~9.5k push/s) | 95/s | 129 ms | **1.09 s** | 100% push, 100% receipt | healthy |
| Group 100 × 2 msg/s (~19.9k push/s) | 199/s | 293 ms | 7.21 s | 90% receipts after drain | push fan-out bound |
| P2P 1000 × 1 msg/s | 950/s | 704 ms | 13.8 s | 1.71 push/msg, 85% receipts in 5 s | overloads MongoDB* |
| Group 1000 × 0.05 msg/s | 6.6/s | 5689 ms | 7.48 s | all 132 sends ACKed, 132k push | gateway fan-out bound* |

\* P2P 1000 was measured before the search-index gating and is a
conservative number. The 1000-member run is not a clean 50 msg/s test: at
0.05 msg/s/user over 20 s each client sends once, so ticker phase and gateway
backpressure make the effective rate 6.6/s. It does show that the control lane
restored ACK reliability (all sent messages ACKed) while the gateway fan-out
remains the capacity limit. A multi-process or longer-window generator is
needed before quoting a 1000-member throughput.

Findings:

- **Kafka and Redis Cluster are not the bottleneck.** ACKs stay at 100% and
  neither service approaches its CPU quota. For P2P the MongoDB write path is
  the limit; for large groups the gateway WebSocket fan-out is.
- **P2P capacity on this host is ~500 msg/s with majority+journal.** Each P2P
  message writes two inbox documents and updates four secondary indexes.
  `majority` waits for a journal group commit on a majority of the replica
  set, so throughput is concurrency-bound. A direct write benchmark against
  the same replica set peaked at ~1070 inserts/s with 48 concurrent writers
  and did not improve at 96. At 950 msg/s offered, the consumer can only
  persist ~500/s,
  the backlog grows, and push latency reflects the queue (P99 13.8 s), not the
  application path. Production needs dedicated MongoDB CPU/IOPS (or a cheaper
  per-message write/read model) before claiming 1k–3k msg/s; a PostgreSQL
  cluster does not help this path.
- **Group persistence batching works.** The keyed dispatcher now drains up to
  `group_batch_size` same-topic messages and writes them with one
  `Store.SaveGroupBatch` InsertMany. In the 100-member/2 msg/s run the logs
  show batches of 16 taking 11–37 ms (≈0.7–2.3 ms/message) and Kafka lag
  stayed at 0. Without batching the same 100-member/1 msg/s run had push P99
  5.97 s; with batching it was 1.09 s. The remaining 100-member/2 msg/s delay
  is the push fan-out, not persistence.
- **The recipient-bucket fan-out was the wrong shape for a single hot group.**
  Every bucket receives every message (each bucket contains some recipients),
  so 16 buckets meant 16 gRPC calls per message instead of dividing the
  message rate. With `group_fanout_buckets: 1`, the gateway's
  `BatchPushToUsers` parallelizes internally: delivered pushes rose from 63.7
  to 99.7 per message, and the 100-member/1 msg/s scenario completed at
  1.09 s P99 after batching. The 16-bucket default remains for now because it
  has not been re-tested for 1000-member groups; the cluster config pins it
  to 1.
- **The 1000-member group SLO is not met by the current gateway stack.** The
  first run (before the control lane) sent 37.9 msg/s but only 1.6% of
  publishes were ACKed; notifications had starved the control FIFO. With the
  control lane, all 132 messages that the generator managed to send were
  ACKed and all 132k pushes were delivered, but the effective publish rate
  collapsed to 6.6 msg/s and push P99 was 7.5 s. This is not a persistence
  limit (50 msg/s is below the per-topic cap and group batching holds lag at
  0). The gateway WebSocket fan-out is the limit. Next options are
  notification batching (`CMD_NOTIFY_BATCH`), an internal msgworker→gateway
  batch-push RPC, more gateway instances/CPU, or a multi-process generator
  that can actually pace 1000 senders at 50 msg/s. The current 100-member
  scenarios are unaffected.
- **Redis Cluster session routing works under load.** Session keys use hash
  tags (`im:session:{userID}`), all six nodes report `cluster_state:ok`, and
  the two gateways shared one OpenFGA store without duplicate bootstrap.

Caveats: this is a shared laptop-class host, not a capacity plan. The host was
also running a browser and IDE; single-run P99 varies by 20–30%. Kafka has one
broker (RF=1), MongoDB is an unsharded replica set, and all services share one
disk. The 20 ms journal interval is *stronger* durability than the 100 ms
default (more fsyncs, less exposure), not a weakening; it mainly shortens the
per-write wait.

## Changes validated in this round

- **Keyed dispatcher batching + `Store.SaveGroupBatch`.** `group_batch_size`
  (16 in the demo/scale/cluster configs) now actually drains same-topic
  messages into one Mongo InsertMany. The consumer falls back to the
  per-message retry/DLQ path on any partial batch or agent trigger.
- **Gateway control lane.** Publish ACKs, auth/heartbeat, receipts and recall
  frames use a small priority queue; notifications stay on the bulk queue.
  This fixed the 1.6%-ACK collapse at 1000 members; the new metric is
  `nonoka_gateway_control_dropped_total`.
- **Search-index write amplification.** `messages_topic_time` and
  `inbox_topic_time` are created only when the Mongo search backend is
  active. Fresh non-search deployments no longer pay those index writes;
  existing indexes are never dropped automatically.
- **SDK resilience.** Gateway selection rotates across `GatewayURLs` on
  reconnect, a `gap` event reports skipped `topic_seq`s, and `MarkSynced`
  advances the tracker after `Messages.Sync` so recovered holes are not
  reported again.
- **Cluster harness fixes.** Zookeeper healthcheck uses a TCP probe (the
  `cub` client hung on IPv6 `localhost`); Mongo init waits for any primary
  instead of assuming `mongo-1`; Mongo gets 3 CPUs and a 20 ms journal commit
  interval; Kafka topic bootstrap is shared with the scale stack.

## Reproduce

```bash
make test-deps-up
go build -o bin/ ./cmd/nonoka-im ./cmd/msgworker ./test/loadtest
docker exec nonoka_kafka_test /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic im-messages --partitions 6 --replication-factor 1

# Terminal 1 (OpenFGA test bootstrap; adapt for other environments)
OPENFGA_API_URL=http://127.0.0.1:8081 OPENFGA_API_TOKEN=nonoka-openfga-test-key \
OPENFGA_AUTO_BOOTSTRAP=true INTERNAL_PUSH_TOKEN=loadtest-internal \
AGENT_SECRET_KEY=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa \
BOT_SECRET_KEY=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb \
./bin/nonoka-im -conf ./configs/loadtest/config.yaml

# Terminal 2
INTERNAL_PUSH_TOKEN=loadtest-internal ./bin/msgworker -conf ./configs/loadtest/config.yaml

# Create tokens once
./bin/loadtest -setup-only -base-url http://127.0.0.1:18000 \
  -users 1000 -tokens-out /tmp/nonoka-tokens.csv

# Measured runs
./bin/loadtest -mode raw -base-url http://127.0.0.1:18000 \
  -ws-url ws://127.0.0.1:18000/ws -tokens-file /tmp/nonoka-tokens.csv \
  -users 1000 -duration 20s -msg-rate 1 -warmup 3s -cooldown 5s

./bin/loadtest -mode raw -base-url http://127.0.0.1:18000 \
  -ws-url ws://127.0.0.1:18000/ws -chat-mode group \
  -tokens-file /tmp/nonoka-tokens.csv -users 100 -duration 20s -msg-rate 2 \
  -warmup 3s -cooldown 5s
```

## Latest verification re-run (after HA/audit/registry changes)

The Redis Sentinel/Cluster support, audit outbox, web gap pull and gateway
registry consolidation are not on the per-message hot path. A fresh single-host
run on the final working tree was used to confirm they did not erase the P1/P2
gains:

| Scenario | Throughput | ACK P99 | Push / Receipt P99 | Completion | Kafka lag |
|---|---:|---:|---:|---|---:|
| P2P 1000 × 1 msg/s | 952/s | 46.8 ms | 282 / 288 ms | 100% after 5 s drain | 0 |
| Group 100 × 2 msg/s (~19.8k push/s) | 198/s | 4.5 ms | 283 / 236 ms | 100% after 5 s drain | 0 |

P99 varies by roughly 20–30% on the shared single-host lab environment (the
earlier run measured 218 ms for both scenarios). The important comparison is
against the pre-P1/P2 baseline: P2P 1000 × 1 msg/s was 22.9 s with only 13% of
receipts completed, and the 100-member group was 2.5 s at half the message rate.
