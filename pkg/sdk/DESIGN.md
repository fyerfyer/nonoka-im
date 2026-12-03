# SDK v1 design

## Goals

- One client entry point with resource modules.
- HTTP for durable writes/reads; WebSocket for live events.
- Stable public types; generated protobuf types stay internal.
- Explicit token sources, typed errors, cursor pagination and idempotent sends.
- A run stream that survives reconnects and falls back to HTTP replay.
- Topic-scoped keyword search and run-source lookup for citations.
- Search stays backend-agnostic: the SDK calls `/v1/message/search`; MongoDB,
  Meilisearch and custom server adapters are implementation details.
- Live application callbacks stay off the WebSocket read path and are ordered
  per topic by a keyed worker pool.
- Delivery is observable: counters and hooks expose reconnects, gaps, drops,
  received messages and send receipts.
- Batch sends use a bounded client-side pipeline without changing the single
  per-connection write lock.
- Topic-scoped state is bounded: conversation clients and the realtime gap
  tracker use conservative LRU caches with documented eviction semantics.
- `Client.Close` is idempotent and deterministic: it stops all SDK goroutines
  and waits for them with a bounded timeout.

## Layers

```text
Client
  internal/transport (single HTTP path)
      token injection + 401 refresh + retry + typed errors + protojson
  Auth/Users/Conversations/Messages/Groups/Files
  Agents/Models/Quotas/Audit/MCP/Skills/Runs
  internal/realtime (connection state machine)
      Realtime (typed event fan-out + stats/hooks)
          ├── eventDispatcher (keyed per-topic workers)
          └── RunStream (replay + live + polling fallback)
```

`Client.New` builds one internal HTTP transport for both generated proto
endpoints and hand-written Agent platform resources. The public API never
exposes `api/im/v1` types. The WebSocket implementation lives in
`pkg/sdk/internal/realtime`; `pkg/sdk` only maps raw packets to public events.

## Send path

`Messages.Send` prefers the authenticated WebSocket when connected, so the
server's send receipt (msg_id/topic_seq) completes the `SendResult`. If the
WebSocket is unavailable it falls back to `POST /v1/message/send`, which only
acknowledges acceptance after Kafka. A short result cache keyed by
`ClientMessageID` makes explicit retries idempotent. A lost receipt is repaired
with `GET /v1/message/by-client-id` (three bounded attempts) instead of
scanning pull pages.

`Messages.SendBatch` is a client-side pipeline over the same `Send` path. It
assigns each item a stable client message ID up front, runs at most
`BatchOptions.MaxInFlight` sends concurrently (default 8, capped at 32) and
returns per-item results/errors in request order. The single WebSocket write
lock is unchanged.

## Realtime fan-out

The WebSocket read loop is the only reader. It decodes packets and publishes
typed events to bounded subscriber channels. `emit` never blocks: a full
subscriber buffer drops the event for that subscriber and increments
`DroppedSubscriptions`. Consumers that need durability use `Messages.Sync` /
`SyncAndMark`, the run replay endpoint, or their own store.

Conversation callbacks are delivered by an `eventDispatcher`: events hash by
topic to one of `DispatcherWorkers` workers, and each worker owns a bounded
queue (`DispatcherQueue`). This preserves per-topic order while allowing
different topics to run concurrently. A full dispatcher queue increments
`DroppedEvents` and invokes the drop hook. `InlineDispatch` bypasses the pool
for tests. `RealtimeStats` snapshots reconnects, gaps, drops, received messages,
send receipts and connection state; `ResetStats` clears the counters.
`OnReconnect` / `OnGap` / `OnDrop` hooks run on SDK goroutines and must be fast.

`RealtimeConfig` uses `DisableAutoReconnect` / `DisableAutoAck` instead of
zero-value booleans, so an explicit false is representable. The internal
connection state machine owns dial/auth/heartbeat/reconnect; `Disconnect`
closes only the socket so a caller or reconnect-storm test can reconnect
without losing subscriptions.

## Lifecycle and bounded topic state

`Client.Close` is idempotent and safe under concurrent calls. It closes the
WebSocket and subscriptions, stops the keyed dispatcher, and waits for the
realtime pump, dispatch loop and workers to exit. The wait is bounded (two
seconds) because a user callback or hook may block; such a callback keeps only
its own goroutine alive after `Close` returns. Callers that never call `Close`
see the previous long-lived behavior.

`Conversations.Get` keeps topic helpers in a 1024-entry LRU. A topic client is
stateless apart from its callbacks, so eviction is safe: the next `Get` builds
a fresh client and the application reinstalls callbacks if needed. The realtime
gap tracker uses the same approach with 4096 topics. Evicting a tracker entry
means the next push for that topic only re-seeds it, exactly like the first
push after subscribing mid-topic; this is documented as a best-effort gap
detector, not an application message store.

## RunStream

1. `GET /v1/agent-runs/{id}/events?afterSeq=0`.
2. Subscribe to realtime events filtered by run ID.
3. Deduplicate sequenced events by `(runID, seq)`. Heartbeats carry `seq 0`
   and are forwarded for liveness without advancing the replay cursor.
4. Poll the replay endpoint every 2s while the WebSocket is unavailable.
5. Close on completed/failed/cancelled; `Err()` carries a typed failure.

Deltas are transient and never persisted in MongoDB; the final answer remains a
normal IM message referenced by `completed.replyMsgId`.

## Non-goals

- Exposing internal protobuf or storage types.
- Owning an application message cache (use `ConversationClient` as a stateless
  topic helper and keep your own store).
- Multi-language SDKs in this phase.
