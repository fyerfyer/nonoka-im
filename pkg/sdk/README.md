# Nonoka IM Go SDK v1

A Go SDK for IM and the Nonoka Agent platform. It exposes resource modules for HTTP APIs plus a typed WebSocket client and resumable agent run streams. The SDK never exposes generated protobuf types.

```bash
go get github.com/fyerfyer/nonoka-im/pkg/sdk
```

## Quick start

```go
ctx := context.Background()

tokens := sdk.NewPasswordTokenSource(
    "http://localhost:8000", "alice", "password123", "my-device",
)

rt := sdk.DefaultRealtimeConfig()
// Optional static override. Leave empty to use GET /v1/dispatch/gateway
// auto-discovery (gatewayUrl + gatewayUrls).
rt.GatewayURLs = []string{"ws://localhost:8000/ws"}
rt.DeviceID = "my-device"

client, err := sdk.New(sdk.Config{
    BaseURL:     "http://localhost:8000",
    TokenSource: tokens,
    Realtime:    rt,
})
if err != nil {
    log.Fatal(err)
}
defer client.Close()

if err := client.Connect(ctx); err != nil {
    log.Fatal(err)
}

conv := client.Conversations.Get(sdk.P2PTopic(1, 2))
conv.SetOnMessage(func(msg *sdk.Message) { fmt.Println(string(msg.Content)) })
result, err := conv.SendText(ctx, "hello!")
```

Server-side SDK clients must set `RealtimeConfig.Origin` when the gateway configures `allowed_origins`; browser clients provide it automatically.

## Lifecycle and cleanup

`Client.Close` is idempotent and safe to call from multiple goroutines. It closes the WebSocket, stops reconnect/heartbeat work and the callback dispatcher, releases idle HTTP sockets, and waits (bounded at 2 seconds) for the realtime pump, dispatch loop and callback workers to exit. A user callback or realtime hook that blocks cannot make `Close` hang forever, but its goroutine may outlive the client; callbacks and hooks must stay short. A closed client cannot be reused.

Messages with attachments use `MediaContent` (not a bare URL):

```go
result, err := client.Messages.SendMedia(ctx, topic, sdk.MessageTypeImage, sdk.MediaContent{
    FileID: uploaded.FileID, URL: uploaded.URL, Name: uploaded.Name,
    Mime: uploaded.Mime, Size: uploaded.Size,
})
```

`Messages.Send` uses the live WebSocket when connected, so the returned `SendResult` contains the server-assigned `MessageID` and `TopicSeq`. Without a WebSocket it falls back to the HTTP API, which returns only the accepted client message ID.

## Message search

Search is scoped to one conversation and uses whatever backend the server has configured (MongoDB fallback, Meilisearch, or a custom server adapter). The SDK only sees the stable search contract:

```go
result, err := client.Messages.Search(ctx, sdk.SearchRequest{
    Topic:   "p2p_1_2",
    Query:   "incident",
    HasFile: false,
    Limit:   20,
})
if errors.Is(err, sdk.ErrSearchUnavailable) {
    // The deployment has no search backend.
}
for _, hit := range result.Hits {
    fmt.Println(hit.MessageID, hit.TopicSeq, hit.Snippet)
}
```

`Query` may be empty only when `HasFile` is true (browse attachments).

## Resources

| Field           | Capabilities                                                               |
| --------------- | -------------------------------------------------------------------------- |
| `Auth`          | register, login, refresh, logout                                           |
| `Users`         | search, presence                                                           |
| `Conversations` | list, mark read, lightweight topic clients, per-topic batch send           |
| `Messages`      | idempotent send/batch send, client-id lookup, pull history/offline, search |
| `Groups`        | create, list, members                                                      |
| `Files`         | upload, download, share                                                    |
| `Agents`        | CRUD, draft, publish, restore, versions, shares, runs, tool catalog        |
| `Models`        | direct-provider catalog, admin create/update/delete/probe                  |
| `Quotas`        | admin user/agent quota CRUD and top usage                                  |
| `Audit`         | admin append-only audit event query                                        |
| `MCP`           | register, discover, test, review, connections                              |
| `Skills`        | create/version/review                                                      |
| `Runs`          | get, events replay, cancel, retry, approve/reject, stream                  |
| `Realtime`      | typed WebSocket events, reconnect, auto-ack                                |

## Agent configuration and models

```go
models, canManage, err := client.Models.List(ctx)
presets, tools, err := client.Agents.Tools(ctx)

agent, err := client.Agents.Create(ctx, sdk.AgentInput{
    Name: "Research Assistant", Instruction: "Be concise.",
    ModelID: models[0].ID,
    CapabilityPresets: []string{"im.read"}, ToolPolicies: map[string]string{},
})
versions, err := client.Agents.Versions(ctx, agent.ID)
```

Agents select one curated model ID. The catalog stores the provider base URL and a `keyRef` (environment variable name), never the provider credential value. Use `Models.Create` / `Models.Update` / `Models.Delete` / `Models.Probe` behind a platform-admin token.

## Typed errors

```go
_, err := client.Agents.Get(ctx, 42)
var apiErr *sdk.APIError
if errors.As(err, &apiErr) {
    fmt.Println(apiErr.StatusCode, apiErr.Code, apiErr.Retryable, apiErr.RequestID)
}
if sdk.IsNotFound(err) { ... }
```

## Token sources

- `sdk.StaticToken("...")`
- `sdk.TokenSourceFunc(func(ctx) (string, error))`
- `sdk.NewPasswordTokenSource(baseURL, username, password, deviceID)` — logs in on first use and refreshes before expiry.
- Implement `TokenSource`/`RefreshableTokenSource` for custom storage.

## Idempotent sends

Pass `ClientMessageID` explicitly when retrying outside the SDK. When omitted, the SDK generates one and reuses it across retries. Successful results are briefly cached by client message ID.

```go
result, err := client.Messages.Send(ctx, sdk.SendRequest{
    Topic: "p2p_1_2", Type: sdk.MessageTypeText,
    Content: []byte("hello"),
    ClientMessageID: "checkout-42",
})

// Resolve the sender's own idempotency key without scanning history.
if result == nil || !result.Confirmed {
    result, err = client.Messages.GetByClientID(ctx, "p2p_1_2", "checkout-42")
}
```

`Messages.Send` uses `GET /v1/message/by-client-id` to recover a lost send receipt; it retries briefly (3 attempts within a 2 second budget) and otherwise returns an unconfirmed result. `GetByClientID` is the direct form of that lookup.

### Batch sends

`Messages.SendBatch` pipelines multiple sends while keeping the underlying per-connection write path unchanged. `MaxInFlight` defaults to 8 and is capped at 32. Each request gets a stable client message ID before it starts, results are returned in request order, and a failing item does not discard the other results.

```go
results, err := client.Messages.SendBatch(ctx, []sdk.SendRequest{
    {Topic: topic, Type: sdk.MessageTypeText, Content: []byte("one")},
    {Topic: topic, Type: sdk.MessageTypeText, Content: []byte("two")},
}, sdk.BatchOptions{MaxInFlight: 8})
if err != nil {
    // Context canceled before every request was dispatched.
}
for _, item := range results {
    if item.Err != nil {
        log.Printf("send %d (%s) failed: %v", item.Index, item.ClientMessageID, item.Err)
        continue
    }
    fmt.Println(item.Result.MessageID)
}
```

`ConversationClient.SendBatch` fills in the conversation topic for every item.

## Agent runs

```go
// Runs are created by sending a mention/DM to a published agent.
run, err := client.Runs.ByReply(ctx, replyMsgID)
if err != nil { ... }

stream := client.Runs.Stream(ctx, run.ID)
defer stream.Close()
for event := range stream.Events() {
    switch event.Type {
    case sdk.RunEventDelta:
        fmt.Print(event.Delta)
    case sdk.RunEventToolStarted:
        fmt.Println("\n[tool]", event.Tool, event.Summary)
    case sdk.RunEventApprovalRequired:
        // Show the approval card; call Approve/Reject when the user decides.
    case sdk.RunEventCompleted:
        fmt.Println("\nreply message:", event.ReplyMsgID)
    }
}
if err := stream.Err(); err != nil { ... }
```

`RunStream` first replays `GET /v1/agent-runs/{id}/events?afterSeq=...`, then follows WebSocket events and polls the replay endpoint after reconnects. Deltas are transient; the final answer still arrives as a normal IM message. Heartbeat events carry `seq 0`; they are forwarded without advancing the replay cursor or hiding a missed sequenced event.

## Realtime events

```go
for event := range client.Realtime.Events() {
    if event.Type == sdk.RealtimeMessage {
        fmt.Println(event.Message.Topic, string(event.Message.Content))
    }
}
```

`Events()` / `Subscribe()` return a typed event channel; `SubscribeWithBuffer(n)` selects a custom buffer (the default is 256). Subscription emission never blocks: a full subscriber buffer drops that event for that subscriber only.

External bot replies can stream through `RealtimeBotStream`: the payload is `event.BotStream`, with `Type` set to `BotStreamStarted`, `BotStreamDelta`, `BotStreamFinal` or `BotStreamAborted`. Deltas are transient; the final message still arrives through the normal IM message event.

`ConversationClient` callbacks (`SetOnMessage`, `SetOnReadReceipt`) do **not** run on the WebSocket read path. A keyed dispatcher hashes each topic to one of `DispatcherWorkers` bounded queues, so callbacks for the same topic stay ordered while different topics can run concurrently. Keep callbacks short and hand heavy work (database writes, rendering, network calls) to your own queue. `RealtimeConfig.InlineDispatch` is available for tests and special cases but is not recommended in production.

`Conversations.Get` caches at most `DefaultConversationCacheSize` (1024) topic clients with LRU eviction. Evicting a topic drops the callbacks installed on that `ConversationClient`; a later `Get` returns a fresh client with no callbacks. Hold the returned pointer for long-lived conversations, or reinstall callbacks after a cache miss. Eviction never removes stored messages.

### Stats and slow-consumer recovery

```go
stats := client.Realtime.Stats()
log.Printf("state=%s reconnects=%d gaps=%d droppedEvents=%d droppedSubs=%d messages=%d receipts=%d",
    stats.State, stats.Reconnects, stats.Gaps, stats.DroppedEvents,
    stats.DroppedSubscriptions, stats.ReceivedMessages, stats.SendReceipts)
client.Realtime.ResetStats()
```

`DroppedEvents` counts events discarded by a full callback-dispatcher queue; `DroppedSubscriptions` counts events missed by a full subscriber buffer. Both mean the app may have a hole and should reconcile with `Messages.Sync` / `SyncAndMark` (or the run replay endpoint for agent deltas). Optional hooks (`RealtimeHooks` / `RealtimeConfig.Hooks`) expose `OnReconnect`, `OnGap` and `OnDrop`; they run on SDK goroutines and must not block.

## Reconnect and gap recovery

### Gateway discovery and rotation

By default the SDK calls `GET /v1/dispatch/gateway` on every connect/reconnect and uses the returned `gatewayUrls` list (with `gatewayUrl` as the preferred entry). Setting `RealtimeConfig.GatewayURLs` to a non-empty list disables discovery and pins the client to that static list; this is useful for fixed deployments or local debugging.

When the active list has more than one gateway, each connect/reconnect attempt starts at the next URL in round-robin order and still falls through the remaining URLs if the preferred one fails. The first connect starts at index 0; after a disconnect the next attempt starts one further along, so a gateway that died is not retried first forever. Single-URL configurations are unchanged.

### Gap events

Push is best-effort under backpressure: a slow client or a full fan-out bucket may drop a notification, while the message stays durable in MongoDB. The SDK tracks the highest `topicSeq` it has seen per topic and emits `RealtimeGap` when a push skips ahead, so the app does not have to poll to notice a hole:

```go
for event := range client.Realtime.Events() {
    switch event.Type {
    case sdk.RealtimeMessage:
        render(event.Message) // apply in topicSeq order
    case sdk.RealtimeGap:
        // ExpectedSeq is the first missing seq (last contiguous push + 1).
        conv := client.Conversations.Get(event.Topic)
        msgs, resumeSeq, err := conv.SyncAndMark(ctx, event.ExpectedSeq-1, 200)
        if err == nil {
            for _, msg := range msgs {
                apply(msg) // in topicSeq order
            }
            storeCursor(event.Topic, resumeSeq)
        }
    }
}
```

`ConversationClient.SyncAndMark` calls `Messages.Sync` and advances the gap tracker only when the pull succeeds. The tracker otherwise only hears about pushes, so without it the next push after the pulled range would report the same hole again. `Realtime.MarkSynced(topic, seq)` remains available when you own the pull loop; it is monotonic and emits no events.

`client.Messages.Sync(ctx, topic, afterSeq, maxMessages)` (or `ConversationClient.Sync`) paginates `/v1/message/pull` in forward mode until the server reports no more pages or the limit is reached. It returns the highest `TopicSeq` actually applied as the resume cursor; it does not use the server's exclusive `nextSeq`, which would skip the first message of the next page. The SDK does not pull automatically.

Gap rules:

- The first push observed for a topic only seeds the tracker; the SDK cannot tell a fresh subscription that starts mid-topic from a real gap.
- Duplicate and out-of-order pushes (`seq <= last`) emit no gap and do not move the tracker backwards.
- The tracker is per topic and survives reconnects. A message pushed while the socket was down leaves a hole, so the first push after reconnect reports it. It keeps at most `DefaultTopicSeqCacheSize` (4096) topics using LRU eviction. An evicted topic re-seeds on its next push and that transition reports no gap; only closing the client clears the whole tracker.
- Only pushes move the tracker automatically. Prefer `SyncAndMark`, which marks only after a successful pull. If you call `Messages.Sync` yourself, follow it with `Realtime.MarkSynced(topic, lastAppliedSeq)` (monotonic, no event) so a later push beyond the pulled range is not reported as the same gap again.

## External bots

`pkg/sdk` is the human/Agent client. External bots use the separate [`pkg/botsdk`](../botsdk/README.md) package and the [External Bot Protocol](../../docs/reference/bot-protocol.md).

## Breaking changes from the old SDK

- `sdk.Options`/`NewClient` were replaced by `Config`/`New`.
- Public types no longer use `api/im/v1`.
- `AutoReconnect`/`AutoAck` are explicit `Disable*` fields in `RealtimeConfig`.
- `SendMessage` uses a stable client message ID and only retries retryable errors.
- Old `ConversationManager` state was removed; `ConversationClient` is a stateless topic helper. Callbacks are installed with `SetOnMessage` / `SetOnReadReceipt` so they can be changed safely after the client starts. Callbacks now run asynchronously on the keyed dispatcher by default and must not block; set `RealtimeConfig.InlineDispatch` only for tests.
- Image/file messages use the JSON `MediaContent` contract. Use `Messages.SendMedia` or pass the metadata returned by `Files.Upload`.
- Server-side WebSocket clients behind an `allowed_origins` gateway must set `RealtimeConfig.Origin`.

## Transport and load-test mode

All HTTP resources, including generated proto endpoints, share `pkg/sdk/internal/transport` for token injection, one-shot 401 refresh, bounded GET/DELETE/PUT retries and typed `APIError` decoding. The WebSocket state machine lives in `pkg/sdk/internal/realtime`.

Request context cancellation is preserved: a canceled or deadline-exceeded call returns `context.Canceled` / `context.DeadlineExceeded` (usable with `errors.Is`) rather than a synthetic `API_UNREACHABLE` error. Connection failures without a canceled context still return a retryable `*APIError` with code `API_UNREACHABLE`. Retries honor the server's `Retry-After` up to 30s and add jitter to the exponential backoff.

`Config.Timeout` / `WithTimeout` apply only when the SDK creates its own HTTP client (`Config.HTTPClient == nil`). A caller-supplied `HTTPClient` is used as-is, so set that client's `Timeout` yourself.

`test/loadtest` can exercise the public SDK instead of a bare WebSocket:

```bash
# SDK HTTP + WebSocket + receipts (pipeline keeps 1 msg/s/user under load)
go run ./test/loadtest -mode sdk -sdk-pipeline -users 300 -duration 60s -msg-rate 1

# group fan-out
go run ./test/loadtest -mode sdk -sdk-pipeline -chat-mode group -users 100 -duration 60s

# reconnect storm (SDK mode only)
go run ./test/loadtest -mode sdk -sdk-pipeline -users 300 -duration 60s \
  -reconnect-every 5s -reconnect-users 10

# raw protocol baseline
go run ./test/loadtest -mode raw -users 300 -duration 60s -msg-rate 1
```

`-msg-size` covers large-message runs; `-mode sdk` and `-mode raw` use the same ring topology so throughput, ACK, push and receipt metrics can be compared. The loadtest disables SDK auto-ack so the raw and SDK modes send the same number of protocol ACKs; production clients should leave auto-ack enabled.
