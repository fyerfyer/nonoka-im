# Nonoka IM — P2P / Group scale baseline and P1/P2 results

> Status: report (2026-11-28)。这是一次性单宿主 lab 快照，不代表当前代码的容量；当前 runbook 见 [../perf-gates.md](../perf-gates.md)，报告索引见 [../README.md](../README.md)。

> Date: 2026-11-28  
> Branch: `feat/perf-scale`  
> Environment: 12 vCPU / 16 GB, all services on one host: 1 Gateway + 1 MsgWorker, PostgreSQL 15, Redis 7, MongoDB 7 single-node replica set, Kafka 3.8.1 (6 partitions), OpenFGA. Tool: `test/loadtest` with `-setup-only` tokens so bcrypt/registration CPU does not contaminate the measured window.

These are single-host lab numbers. The relative changes and the bottleneck locations are the useful part; production capacity depends on CPU, disk, network and replica-set topology.

> **Durability note.** The single-host tables in this section use `configs/loadtest/config.yaml`: MongoDB `write_concern: w1`, Kafka `required_acks: one`, `async: true`. They measure the ceiling of the application and transport path, not the production durability defaults. The cluster section below repeats the benchmark with MongoDB `majority` + journal and Kafka `acks=all`, `async=false`.

## 中文摘要

这份报告记录 2026-11 的 P2P/group scale baseline 和 P1/P2 优化前后对比。主要结论：

- 旧链路把 Kafka partition 映射到 worker，6 partitions 只有 6 个活跃 handler；后来改成 keyed worker pool，并发与 partition 数解耦。
- 旧链路每条消息做多次串行存储 round-trip，并且群消息在 consume path 上按成员 UPSERT conversation；这是当时 MsgWorker 的主要 CPU/延迟来源。
- 旧 push 是 per-topic 单有序 shard，hot group 会把整个 fan-out 串行化；后来引入 batch/ordered lane。
- 单宿主数字只用于相对变化和瓶颈定位，不是生产容量。durability profile（`w1`/`acks=one` vs `majority`/`acks=all`）必须和数字一起读。

下面的英文正文保留原始记录，便于对照。

## Baseline (before P1/P2)

| Scenario                          | Throughput | ACK P99 | Push/Receipt P99 | Completion          | Kafka lag after |
| --------------------------------- | ---------: | ------: | ---------------: | ------------------- | --------------: |
| P2P 100 × 1 msg/s                 |       97/s |  5.9 ms |     225 / 234 ms | 100%                |               0 |
| P2P 300 × 2 msg/s                 |      600/s | 16.9 ms |     477 / 486 ms | 100%                |               0 |
| P2P 1000 × 1 msg/s                |      954/s |   58 ms |       **22.9 s** | receipts 2505/19079 |           11112 |
| Group 100 × 1 msg/s (~10k push/s) |       98/s |  5.9 ms |        **2.5 s** | 100%                |               0 |

The key profile findings were:

- The Kafka consumer mapped `partition → worker`, so 6 partitions meant only 6 active handlers regardless of `workerCount`.
- Every message did several sequential storage round-trips: Mongo duplicate pre-read, a P2P Mongo transaction, Redis sender-cache write, and a synchronous PostgreSQL conversation UPSERT.
- A group message UPSERTed one `conversations` row per member on the consume path. For 100 members at 100 msg/s that is 10k rows/s; it accounted for ~31% of MsgWorker CPU and ~16% of wall time.
- Push was one ordered shard per topic, so a hot group serialized the whole fan-out behind one worker.

## After P1/P2

| Scenario | Throughput | ACK P99 | Push/Receipt P99 | Completion | Kafka lag after |
| --- | --: | --: | --: | --- | --: |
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

The single-host numbers above use `configs/loadtest/config.yaml`, which is the **relaxed-durability ceiling**: MongoDB `write_concern: w1`, Kafka `required_acks: one`, `async: true`. The demo, scale and cluster configs use the production defaults: MongoDB `majority`, Kafka `acks=all`, `async=false`. The two sets of numbers answer different questions and should not be compared directly.

The cluster stack (`docker-compose.cluster.yml`) was run as:

- 2 gateways behind nginx (`:18000`), 3 msgworkers in `msgworker-group`;
- Redis Cluster 3 masters + 3 replicas;
- MongoDB 3-node `rs0` replica set with majority + journaled commits (`--journalCommitInterval 20`);
- Kafka 12 partitions, single broker, `acks=all`;
- PostgreSQL + OpenFGA for auth/conversation state;
- one shared 12 vCPU / 16 GiB host also running a desktop/IDE.

原始 run 为本地证据，不随仓库提交；curated 结果见本文。当时的原始目录名为 `test/loadtest/reports/cluster-final/`。

| Scenario | Offered | ACK P99 | Push P99 | Delivery | Result |
| --- | --: | --: | --: | --- | --- |
| P2P 300 × 1 msg/s | 286/s | 282 ms | **606 ms** | 100% push, 100% receipt | healthy |
| Group 100 × 1 msg/s (~9.5k push/s) | 95/s | 129 ms | **1.09 s** | 100% push, 100% receipt | healthy |
| Group 100 × 2 msg/s (~19.9k push/s) | 199/s | 293 ms | 7.21 s | 90% receipts after drain | push fan-out bound |
| P2P 1000 × 1 msg/s | 950/s | 704 ms | 13.8 s | 1.71 push/msg, 85% receipts in 5 s | overloads MongoDB\* |
| Group 1000 × 0.05 msg/s | 6.6/s | 5689 ms | 7.48 s | all 132 sends ACKed, 132k push | gateway fan-out bound\* |

\* P2P 1000 was measured before the search-index gating and is a conservative number. The 1000-member run is not a clean 50 msg/s test: at 0.05 msg/s/user over 20 s each client sends once, so ticker phase and gateway backpressure make the effective rate 6.6/s. It does show that the control lane restored ACK reliability (all sent messages ACKed) while the gateway fan-out remains the capacity limit. A multi-process or longer-window generator is needed before quoting a 1000-member throughput.

Findings:

- **Kafka and Redis Cluster are not the bottleneck.** ACKs stay at 100% and neither service approaches its CPU quota. For P2P the MongoDB write path is the limit; for large groups the gateway WebSocket fan-out is.
- **P2P capacity on this host is ~500 msg/s with majority+journal.** Each P2P message writes two inbox documents and updates four secondary indexes. `majority` waits for a journal group commit on a majority of the replica set, so throughput is concurrency-bound. A direct write benchmark against the same replica set peaked at ~1070 inserts/s with 48 concurrent writers and did not improve at 96. At 950 msg/s offered, the consumer can only persist ~500/s, the backlog grows, and push latency reflects the queue (P99 13.8 s), not the application path. Production needs dedicated MongoDB CPU/IOPS (or a cheaper per-message write/read model) before claiming 1k–3k msg/s; a PostgreSQL cluster does not help this path.
- **Group persistence batching works.** The keyed dispatcher now drains up to `group_batch_size` same-topic messages and writes them with one `Store.SaveGroupBatch` InsertMany. In the 100-member/2 msg/s run the logs show batches of 16 taking 11–37 ms (≈0.7–2.3 ms/message) and Kafka lag stayed at 0. Without batching the same 100-member/1 msg/s run had push P99 5.97 s; with batching it was 1.09 s. The remaining 100-member/2 msg/s delay is the push fan-out, not persistence.
- **The recipient-bucket fan-out was the wrong shape for a single hot group.** Every bucket receives every message (each bucket contains some recipients), so 16 buckets meant 16 gRPC calls per message instead of dividing the message rate. With `group_fanout_buckets: 1`, the gateway's `BatchPushToUsers` parallelizes internally: delivered pushes rose from 63.7 to 99.7 per message, and the 100-member/1 msg/s scenario completed at 1.09 s P99 after batching. The 16-bucket default remains for now because it has not been re-tested for 1000-member groups; the cluster config pins it to 1.
- **The 1000-member group SLO is not met by the current gateway stack.** The first run (before the control lane) sent 37.9 msg/s but only 1.6% of publishes were ACKed; notifications had starved the control FIFO. With the control lane, all 132 messages that the generator managed to send were ACKed and all 132k pushes were delivered, but the effective publish rate collapsed to 6.6 msg/s and push P99 was 7.5 s. This is not a persistence limit (50 msg/s is below the per-topic cap and group batching holds lag at 0). The gateway WebSocket fan-out is the limit. Next options are notification batching (`CMD_NOTIFY_BATCH`), an internal msgworker→gateway batch-push RPC, more gateway instances/CPU, or a multi-process generator that can actually pace 1000 senders at 50 msg/s. The current 100-member scenarios are unaffected.
- **Redis Cluster session routing works under load.** Session keys use hash tags (`im:session:{userID}`), all six nodes report `cluster_state:ok`, and the two gateways shared one OpenFGA store without duplicate bootstrap.

Caveats: this is a shared laptop-class host, not a capacity plan. The host was also running a browser and IDE; single-run P99 varies by 20–30%. Kafka has one broker (RF=1), MongoDB is an unsharded replica set, and all services share one disk. The 20 ms journal interval is _stronger_ durability than the 100 ms default (more fsyncs, less exposure), not a weakening; it mainly shortens the per-write wait.

## Changes validated in this round

- **Keyed dispatcher batching + `Store.SaveGroupBatch`.** `group_batch_size` (16 in the demo/scale/cluster configs) now actually drains same-topic messages into one Mongo InsertMany. The consumer falls back to the per-message retry/DLQ path on any partial batch or agent trigger.
- **Gateway control lane.** Publish ACKs, auth/heartbeat, receipts and recall frames use a small priority queue; notifications stay on the bulk queue. This fixed the 1.6%-ACK collapse at 1000 members; the new metric is `nonoka_gateway_control_dropped_total`.
- **Search-index write amplification.** `messages_topic_time` and `inbox_topic_time` are created only when the Mongo search backend is active. Fresh non-search deployments no longer pay those index writes; existing indexes are never dropped automatically.
- **SDK resilience.** Gateway selection rotates across `GatewayURLs` on reconnect, a `gap` event reports skipped `topic_seq`s, and `MarkSynced` advances the tracker after `Messages.Sync` so recovered holes are not reported again.
- **Cluster harness fixes.** Zookeeper healthcheck uses a TCP probe (the `cub` client hung on IPv6 `localhost`); Mongo init waits for any primary instead of assuming `mongo-1`; Mongo gets 3 CPUs and a 20 ms journal commit interval; Kafka topic bootstrap is shared with the scale stack.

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

The Redis Sentinel/Cluster support, audit outbox, web gap pull and gateway registry consolidation are not on the per-message hot path. A fresh single-host run on the final working tree was used to confirm they did not erase the P1/P2 gains:

| Scenario                            | Throughput | ACK P99 | Push / Receipt P99 | Completion           | Kafka lag |
| ----------------------------------- | ---------: | ------: | -----------------: | -------------------- | --------: |
| P2P 1000 × 1 msg/s                  |      952/s | 46.8 ms |       282 / 288 ms | 100% after 5 s drain |         0 |
| Group 100 × 2 msg/s (~19.8k push/s) |      198/s |  4.5 ms |       283 / 236 ms | 100% after 5 s drain |         0 |

P99 varies by roughly 20–30% on the shared single-host lab environment (the earlier run measured 218 ms for both scenarios). The important comparison is against the pre-P1/P2 baseline: P2P 1000 × 1 msg/s was 22.9 s with only 13% of receipts completed, and the 100-member group was 2.5 s at half the message rate.

## Generator correction and internal BatchPushMessages (2026-11-29)

The earlier 1000-member `0.05 msg/s/user` row is **not a capacity result**. The legacy generator used one `time.Ticker` per client: at a 20 s interval every client fired at the end of a 20 s window, so a 20 s run sent only 1 message instead of ~1000. The measured `6.6 msg/s` was ticker phase plus queue drain, not gateway throughput. The 100-member rows were also affected by synchronized ticker bursts (all users firing on the same 0.5 s boundary).

The generator now has a smooth absolute-deadline scheduler with a global phase, multi-process sharding, a shared group-setup mode, and a `scripts/loadtest-group.sh` runner that gates on Kafka lag 0. A production change in the same round adds the internal `PushService/BatchPushMessages` RPC and opportunistic push-queue draining; it does not change the client protocol.

Environment: 12 vCPU / 16 GB shared host, one gateway, one msgworker, test dependencies (`configs/loadtest/config.yaml`: Mongo `w1`, Kafka `acks=one`). Push latency is client-measured for messages originated by that shard; the aggregate p99 is the maximum across shards (conservative). Repeat runs vary by 20–30% because the load generator and services share the host.

| Scenario                                       | Offered | Sent | ACK P99 |     Push P99 | Receipts | Drops |
| ---------------------------------------------- | ------: | ---: | ------: | -----------: | -------: | ----: |
| Group 100 × 2 msg/s, 2 shards, 20s             | 200.1/s | 4001 | 20.2 ms |  **51.6 ms** |     100% |     0 |
| Group 1000 × 0.05 msg/s, 4 shards, 20s         |  50.1/s | 1001 | 61.5 ms | **168.3 ms** |     100% |     0 |
| Group 1000 × 0.05 msg/s, 4 shards, 60s (run 1) |  50.0/s | 3000 | 70.9 ms | **732.5 ms** |     100% |     0 |
| Group 1000 × 0.05 msg/s, 4 shards, 60s (run 2) |  50.0/s | 3000 | 44.5 ms | **176.8 ms** |     100% |     0 |

Notes:

- The 1000-member runs delivered 1.0M (20 s) and 3.0M (60 s) pushes with `nonoka_gateway_push_dropped_total=0`, `nonoka_msgworker_push_dropped_total=0` and Kafka lag 0 after the run.
- In the first 60 s run, `nonoka_msgworker_push_batch_total=789` for ~3.3k consumed messages (≈4.2 messages/RPC), with `nonoka_msgworker_push_batch_fallbacks_total=0`. This is the internal batch path working as intended.
- The old 100 × 2 result (P99 1.0–4.8 s) was dominated by a single generator process and synchronized bursts. With two smooth shards the same 200 msg/s / 20k push/s load completed at P99 ≈52 ms.
- `group_fanout_buckets` is now 1 by default for a hot group. The gateway already parallelizes recipients inside one batch call; 16 buckets multiplied gRPC/routing calls per message and produced worse tails.
- `group_batch_timeout` is removed from configs and marked deprecated in the config proto. Group batching is opportunistic: the keyed dispatcher drains whatever is already queued, with no fill-wait.

Next capacity gate: run the same 1000 × 0.05 × 60s matrix through the scale stack (two gateways) and record per-gateway CPU/queue depth. Only if that still misses the target should protocol-level `CMD_NOTIFY_BATCH` be considered.

### Two-gateway scale-out smoke (2026-11-29)

Two gateway processes shared the same Redis session registry, one msgworker and the test dependencies. The generator connected half of each shard's users to `ws://127.0.0.1:18000/ws` and half to `ws://127.0.0.1:18002/ws`; group pushes were routed by the Redis session index.

| Scenario                               | Offered | Push P99 | ACK P99 | Receipts | Drops |
| -------------------------------------- | ------: | -------: | ------: | -------: | ----: |
| Group 100 × 2 msg/s, 2 shards, 20s     |   200/s |  73.4 ms | 22.1 ms |     100% |     0 |
| Group 1000 × 0.05 msg/s, 4 shards, 20s |    50/s | 137.7 ms | 51.4 ms |     100% |     0 |

Both gateways reported the same push count (805k over the two runs, including warmup), so routing split the fan-out evenly. The single-gateway 1000-member P99 was 168 ms; 137 ms here is a modest improvement rather than a doubling, because 50k push/s is still within one gateway's measured capacity. The experiment validates cross-node routing and batch delivery, not the maximum two-gateway throughput. A 1000 × 0.1 msg/s (100k push/s) run is the next scale-out measurement.

### 1000-member group at 0.1 msg/s/user, two gateways (100k push/s)

The same two-gateway setup was pushed to 1000 users × 0.1 msg/s/user = 100 msg/s offered, i.e. 100k deliveries/s. Eight generator shards (125 users each) kept the client process from becoming the throughput bottleneck.

| Metric                                         |                        Result |
| ---------------------------------------------- | ----------------------------: |
| Sent / ACKed / receipts                        |            2000 / 2000 / 2000 |
| Effective send rate                            |                   100.0 msg/s |
| Delivery volume                                | 2.0M in 20s = **100k push/s** |
| ACK P99                                        |                       35.0 ms |
| Push P99                                       |                  **134.3 ms** |
| Receipt P99                                    |                      193.2 ms |
| Gateway push drops / control drops             |                         0 / 0 |
| Msgworker batch fallbacks / failures / retries |                     0 / 0 / 0 |
| Kafka lag after                                |                             0 |
| Scheduler deficit / skipped ticks              |                         0 / 0 |

Both gateways received exactly 500 connections, 1250 publishes and 1.25M push frames (including 5s warmup). Gateway-internal enqueue latency was ~9 µs mean (P99 ≤0.1 ms), while client-observed P99 was 134 ms; the run is generator-side latency-bound, not gateway- or msgworker-throughput-bound. This is the current demonstrated single-hot-group ceiling on the shared 12 vCPU / 16 GB lab host. A separate generator host or more gateways would be needed to find the true two-gateway ceiling above 100k push/s.

## Auto-ACK load: the hidden group fan-out amplifier (2026-11-30)

Every real Web/SDK client auto-ACKs each `CMD_NOTIFY`. The load generator did not, so the earlier push numbers were missing the ACK path. A dedicated `-auto-ack` mode exposed a real IM bug:

- Group ACKs were persisted one `delivery_status` row per recipient per message (the collection has no read path), and each ACK pushed one delivery receipt to the sender.
- At 100 users × 2 msg/s (20k ACKs/s), a single gateway dropped **451,547** receipt tasks in ~25s, wrote an **88 MB** log of queue-full warnings, and Push P99 rose from ~52 ms to **218/220 ms**.
- At 1000 users × 0.05 msg/s (50k ACKs/s), the same pattern dropped 53,346 receipt tasks and drove Push P99 to ~350 ms.

Fix: group ACKs are now handled inline (no Mongo write and no per-recipient delivery-status row), and at most one delivery receipt is emitted per `(topic, topic_seq)` per gateway. P2P/system ACKs still use the bounded async worker and inbox updates. Receipt-drop logging is sampled and counted with `nonoka_gateway_receipt_dropped_total`.

| Scenario (auto-ack) | Before | After |
| --- | --: | --: |
| Group 100 × 2 msg/s, 20s | Push P99 218–220 ms; receipt drops 451,547; 88 MB log | **Push P99 28.7–30.3 ms; drops 0; no log growth** |
| Group 1000 × 0.05 msg/s, 20s | Push P99 ~350 ms; receipt drops 53,346 | **Push P99 233–255 ms; drops 0; no log growth** |

The 1000-member auto-ack run still carries 50k inbound ACK packets/s and measures ~85–96 ms mean push latency; that is client-protocol traffic cost, not Mongo/receipt amplification. A future client-side ACK coalescer can reduce the inbound packet rate, but the server no longer amplifies it into O(N²) writes and receipts.
