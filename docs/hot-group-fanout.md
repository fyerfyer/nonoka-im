# Hot-group fan-out: protocol batching and ordered delivery lanes

Status: implemented on `feat/hot-group-fanout`. This document records the
design, invariants and benchmark procedure. It replaces the old per-message
`CMD_NOTIFY` shape; no backward-compatible path is kept.

## Problem

A 1000-member group at 100 msg/s produces 100k logical pushes/s. The previous
pipeline had three independent cost multipliers:

1. One Kafka key (the topic) means one consumer lane. That is fine for
   persistence order, but the same lane also drove fan-out.
2. The gateway sent one WebSocket frame per message per recipient. At 100k
   push/s that is 100k frame writes, 100k client parse tasks and 100k ACK
   frames per second.
3. Conversation summaries were written as an O(members) PostgreSQL UPSERT on
   every coalescer flush, with twelve bind parameters per member.

Kafka partition count alone cannot fix a hot key. Salting the topic key would
break `topic_seq` order or require a second sequencer; at 100 msg/s a single
partition is not the limiting factor. The fix is to make the single-key work
cheaper and to decouple delivery from persistence.

## Delivery contract

- `topic_seq` is allocated and persisted by one ordered lane per topic.
- A persisted group batch is delivered through one or more **ordered delivery
  lanes**. A user maps to exactly one lane by user ID.
- Chunks and batches are processed sequentially; lanes only split the recipient
  set of one chunk. Therefore a user observes `topic_seq` order even when
  several lanes run concurrently.
- Delivery is at-least-once and best-effort for live sockets. A dropped or
  failed push is recoverable by pull / gap sync; there is no per-recipient
  retry storm for group messages.
- The gateway sends one `CMD_NOTIFY_BATCH` frame per recipient per batch. The
  client sends one `CMD_ACK_BATCH` per received frame. The gateway claims the
  first ACK per `(topic, seq)` for the delivery receipt, so 1000 recipient ACKs
  do not create 1000 receipts.

## Protocol

`api/im/v1/packet.proto` adds:

- `CMD_NOTIFY_BATCH = 13` with `NotifyBatch { topic, repeated MessagePush }`.
- `CMD_ACK_BATCH = 14` with `AckBatchRequest { repeated AckRequest }`.

The old single-message `CMD_NOTIFY` enum value/payload is removed. All message
pushes, including single-message P2P/system pushes, use the batch envelope with
one element. `CMD_ACK` remains for manual single-message acknowledgement.

## Message flow

```text
Gateway -> Kafka (key=topic)
  -> msgworker keyed dispatcher (topic order, batch up to group_batch_size)
       -> Mongo SaveGroupBatch
       -> ConversationCoalescer.EnqueueBatch (one recipient scan per batch)
       -> push shard (topic order)
            -> chunk by 64 messages and 1 MiB
            -> split recipients into L lanes by uid % L
            -> each lane: BatchPushMessages(topic, chunk, laneUsers)
                 -> gateway: one CMD_NOTIFY_BATCH frame per user
                 -> client: one CMD_ACK_BATCH per frame
```

## Configuration

| Key | Meaning | Scale/perf |
| --- | --- | --- |
| `msgworker.group_batch_size` | Max same-topic messages persisted in one Mongo insert | 32 |
| `msgworker.group_fanout_lanes` | Max ordered delivery lanes per chunk | 4 |
| `msgworker.group_fanout_min_users` | Recipients per lane before adding another lane | 250 |
| `msgworker.conversation_flush_interval` | Coalesced summary flush interval | 1s |

A 1000-member group therefore uses four lanes of ~250 users. A 100-member group
automatically uses one lane.

## Backpressure and memory

- Each connection's data lane is bounded by both 1024 frames and 4 MiB of
  queued bytes. A batch frame can be ~1 MiB, so a frame-count-only bound would
  allow excessive per-connection memory.
- The msgworker push shard queue remains bounded; when it is full the live push
  is dropped and the durable message is recovered by pull.
- The gateway rejects a batch above 64 messages or an estimated 1 MiB payload.
  The app splits by count and bytes before the RPC.

## Conversation summaries

`ConversationCoalescer.EnqueueBatch` folds one group batch into one pending
topic entry. The data layer flushes one PostgreSQL statement built from
`unnest()` arrays (nine bind parameters regardless of member count) instead of
one `VALUES` row with twelve parameters per member. The statement preserves:

- monotonic `last_seq`/preview;
- no double count for a duplicate flush of the same seq;
- no unread resurrection after a read receipt;
- per-sender read cursors when a batch contains several senders.

The old per-message UPSERT remains only as the synchronous fallback used by
tests/embedders without a coalescer.

## Benchmark procedure

Use the lean perf stack; do not benchmark the full demo stack (web, agent,
bot, Meilisearch, Jaeger and Bifrost compete for the same 12 vCPUs):

```bash
make demo-perf
DURATION=30s WARMUP=5s COOLDOWN=10s SCENARIOS=ack-50k PROFILE=1 \
  ./scripts/perf-gates.sh
DURATION=30s WARMUP=5s COOLDOWN=10s SCENARIOS=ack-100k PROFILE=1 \
  SKIP_SETUP=1 ./scripts/perf-gates.sh
```

The gate checks scheduled fan-out, gateway push delta, publish ACK ratio,
zero drops/DLQ and Kafka lag. CPU profiles and cgroup `cpu.stat` snapshots are
written under the report directory when `PROFILE=1`.

## Measured result (2026-12-01)

On the 12 vCPU host, lean scale stack, 1000-member group, 2 gateways and 3
msgworkers:

| Scenario | Gateway push/s | Push P99 | ACK P99 | Drops | Lag |
| --- | ---: | ---: | ---: | ---: | ---: |
| ack-50k | 58,450 | 691 ms | 664 ms | 0 | 0 |
| ack-100k | 116,897 | 1,059 ms | 860 ms | 0 | 0 |

The previous stack failed both gates with Push P99 of 35–43 s. The remaining
cgroup throttle at 100k was nginx (1 CPU); gateway and msgworker were unthrottled.
Raw report: `test/loadtest/reports/perf-gates-20261201-002136/`.

## What this does not solve

- P2P MongoDB majority write capacity is a separate storage problem.
- Multi-gateway HA/failover is a separate phase.
- Very large groups with millions of members would need lazy delivery
  (only active viewers) and/or a dedicated fan-out service; 1000 members do not.
