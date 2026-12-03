# IM hardening — 2026-12

> Historical document. It records a past hardening round and may not match the
> current code. See [`docs/history/README.md`](README.md).

This round closes the correctness/operations backlog recorded in
`docs/im-review-2026-11.md` and records the first production-durability scale
gate results. It is intentionally not backward compatible: old code paths that
had no readers (such as `delivery_status`) were removed instead of kept as
shims.

## Fixed

### 1. Canonical duplicate repair and lost send receipts

- P2P, group, group-batch and system duplicates now normalize the caller's
  message to the canonical `msg_id/topic_seq/timestamp/content/mentions`.
- Reusing a `client_msg_id` with different payload returns
  `CLIENT_MSG_ID_CONFLICT` (HTTP 409, gateway code 4090) instead of silently
  accepting a second logical message.
- A duplicate carries `ReceiptOnly`: recipients are not notified again, but the
  sender gets a canonical send receipt through the same ordered push pipeline.
- `GET /v1/message/by-client-id` and SDK `Messages.GetByClientID` resolve a lost
  receipt in one request. `lookupSent` no longer scans 25 pull pages.

### 2. Exact unread / read convergence

- `conversations.last_read_seq` is the single read cursor.
- WS and HTTP mark-read use the same `QueryService` path: count messages in
  `(last_read_seq, upToSeq]` from MongoDB, then CAS-decrement `unread_count`.
- Sequence gaps from the range allocator no longer inflate unread.
- A read receipt that arrives before the conversation summary creates a
  placeholder row; the later coalescer flush still installs preview/last_seq
  without resurrecting unread.
- HTTP `MarkConversationRead` accepts `up_to_seq`; the web client sends its
  current `lastSeq`; SDK exposes `Conversations.MarkReadUpTo` and
  `ConversationClient.MarkReadUpTo`.

### 3. Dependency outage and DLQ recovery

- Transient infrastructure errors (deadlines/network/broker/DB timeouts) retry
  until recovery instead of consuming the poison budget. A finite cap is still
  configurable.
- DLQ entries carry `x-dlq-class=transient|poison`, source topic/partition/offset
  and replay counters.
- `internal/kafka/replay.go` runs a DLQ replayer as a Kratos lifecycle server.
  Only transient messages are replayed; poison messages stay in the DLQ.
  Messages that exceed the replay limit are parked in `<dlq>-parked`.
- Kafka topics and compose bootstrap include the park topics.

### 4. Agent outbox ordering and search outbox batching

- `ClaimOutbox` no longer runs a `$lookup` per due row. A per-topic head state
  collection (`agent_outbox_topics`) and a `head` flag turn claims into one
  indexed `findOneAndUpdate`.
- Publish/abandon/replay transitions advance the head in the same Mongo
  transaction as the row state change. A one-time idempotent
  `RebuildOutboxHeads` backfills legacy rows.
- Added outbox indexes for head claims, stats and pruning.
- Group-batch search outbox enqueue is one unordered `InsertMany` with a
  partial unique `(op, doc_id)` index for outstanding tasks.

### 5. Snowflake lease safety

- Lease TTL is 30 s, refresh 10 s, local safety margin 10 s.
- ID generation checks a local validity deadline and fails closed before Redis
  can hand the node ID to another process.
- A generation mutex fences `Release`/lease loss against an in-flight
  `Generate`, so a graceful release cannot race a new owner.
- `IDGenerator.NextID` now returns an error; msgworker retries instead of
  persisting a potentially colliding ID.

### 6. Bounded shutdown

- Gateway `WebSocketServer.Shutdown` rejects new upgrades, sends Going Away,
  cancels handler work, waits for tasks/connections and force-closes at the
  deadline.
- All gateway handlers use a lifecycle base context instead of
  `context.Background()`.
- Msgworker now owns a cancelable run context, cancels background/outbox loops
  and waits for them; its handler drain is bounded.
- Gateway, msgworker, agent-worker and bot-worker set a Kratos stop timeout.
  The msgworker DLQ replayer is a lifecycle server, not an untracked goroutine.

### 7. SDK high-concurrency shape

- Conversation callbacks run on a keyed dispatcher: same topic ordered, topics
  concurrent, bounded queues, drop counters and optional hooks.
- `RealtimeStats` exposes reconnects, gaps, dropped events/subscriptions,
  received messages, send receipts and state.
- `SubscribeWithBuffer`, `SetHooks`, `SyncAndMark`, `MarkReadUpTo`,
  `Messages.SendBatch` and `ConversationClient.SendBatch` are available.
- SDK docs state the callback rule: return quickly, move heavy work to your own
  queue; use Stats + Sync for slow consumers.

### 8. Cleanup

- Removed the `delivery_status` collection, index and fallback write path. Group
  ACKs were already inline; P2P/system ACKs update the inbox/mention inbox.
- Removed the old duplicate-skip path, sequence-difference unread calculation,
  per-row outbox `$lookup`, per-message group search inserts and the 25-page
  receipt lookup.

## Remaining scaling work

The production-durability scale gate did not reach 100k push/s for a
1000-member group on the shared 12 vCPU host. The detailed numbers and
bottleneck breakdown are in `docs/perf-gates-2026-12.md`. In short:

- Group conversation summaries are still O(members) per message in PostgreSQL.
- A hot group still has one Kafka key and one push shard.
- P2P majority+journal writes on this 3-node replica set plateau at roughly
  288–342 msg/s for 48–96 writers.
- Protocol-level notify batching and lane-based group delivery remain the next
  architectural options; neither was shipped before measuring the current
  ceiling.

The 100-member × 1 msg/s auto-ACK run (10k push/s, 100% ACK/receipts, Push P99
652 ms) confirms the normal path is healthy; the gap is specific to very large
hot groups and the production-durability write/fan-out shape.
