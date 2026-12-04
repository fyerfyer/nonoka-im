# Nonoka External Bot SDK (Go)

Reference implementation of the [External Bot Protocol v1](../../docs/reference/bot-protocol.md).

```bash
go get github.com/fyerfyer/nonoka-im/pkg/botsdk
```

It provides:

- typed HTTP client for sending text, resolving receipts and reading history;
- Standard Webhooks signature verification with an optional deduper;
- a streaming reply helper (`NewStream` → `Write`/`WriteBatch` → `Finalize`) that coalesces deltas by time and size;
- typed `APIError` and retry handling for retryable failures.

No Python or Node SDK is published. Those languages use the HTTP contract in `docs/reference/bot-protocol.md`.

## Quick start

```go
client, err := botsdk.New(botsdk.Config{
    BaseURL: "http://localhost:8000",
    Token:   os.Getenv("NONOKA_BOT_TOKEN"),
    ReceiptTimeout: 3 * time.Second,
})
if err != nil {
    log.Fatal(err)
}
defer client.Close() // release idle sockets on shutdown

webhook, err := botsdk.NewWebhook(botsdk.WebhookConfig{
    Secret:  os.Getenv("NONOKA_WEBHOOK_SECRET"),
    Deduper: botsdk.NewMemoryDeduper(24*time.Hour, 10000),
})
if err != nil {
    log.Fatal(err)
}

handle := func(ctx context.Context, ev *botsdk.Event) error {
    if ev.Data.Message == nil {
        return nil
    }
    _, err := client.SendText(ctx, ev.Data.Message.Topic, "收到："+ev.Data.Message.Content)
    return err
}
webhook.OnMention(handle).OnDirect(handle)

http.Handle("/webhook", webhook)
log.Fatal(http.ListenAndServe(":8095", nil))
```

The full runnable example is in [`examples/bot`](../../examples/bot/main.go).

## HTTP transport and retries

When `Config.HTTPClient` is nil, `New` builds a 30s client with a keep-alive pool sized for concurrent sends (`MaxIdleConns` 256, `MaxIdleConnsPerHost` 64, `IdleConnTimeout` 90s, `TLSHandshakeTimeout` 10s). Tune it with `PoolConfig`, supply a custom `Transport`, or pass a fully custom `HTTPClient`. The SDK never closes a caller-owned transport.

JSON requests retry retryable transport errors, `429` and `5xx` responses three times total by default. `MaxRetries` sets the number of additional attempts (negative disables retries); `RetryBaseDelay` and `RetryMaxDelay` bound the exponential backoff (200ms base, 10s cap by default). Exponential delays add up to 50% jitter. A `Retry-After` header or the API's `retryAfterMs` is honored up to 30s and further capped by `RetryMaxDelay`. Stream chunk/finalize requests use the stream's own `WithMaxRetries` budget, so the client-level policy is not applied a second time.

Call `client.Close()` (or `client.CloseIdleConnections()`) when shutting down to release idle sockets. `Close` is idempotent and safe with concurrent use; neither method interrupts in-flight requests or closes a caller-supplied transport. A `Client` remains usable after `Close` and opens new connections when needed.

## Webhooks

`WebhookConfig.MaxInFlight` (default 256) bounds concurrently handled events. Over the limit, and for an event id that is already being processed, the handler returns `503` without running the handler or marking the event as seen, so the sender can retry. Dedupe is still applied before the handler and marked only after it succeeds.

## Streaming replies

`NewStream` creates an ephemeral reply. Deltas are buffered and posted as coalesced chunks, either when the buffer reaches `BatchSize` bytes or when `FlushInterval` elapses, whichever comes first. `Finalize` flushes any pending delta before persisting the complete text.

```go
stream, err := client.NewStream(ctx, topic,
    botsdk.WithClientMsgID("answer-42"),
    botsdk.WithFlushInterval(50*time.Millisecond),
    botsdk.WithBatchSize(256),
    botsdk.WithMaxPendingBytes(64<<10),
)
if err != nil {
    return err
}
defer stream.Close() // discard local state; use Abort to remove the bubble

for delta := range chunks {
    if err := stream.Write(ctx, delta); err != nil {
        if errors.Is(err, botsdk.ErrStreamBackpressure) {
            _ = stream.Flush(ctx)
            // The delta was not accepted; retry it after flushing.
            err = stream.Write(ctx, delta)
        }
        if err != nil {
            _ = stream.Abort(ctx)
            return err
        }
    }
}

result, err := stream.Finalize(ctx, fullText)
```

| Option                   | Default     | Meaning                                                               |
| ------------------------ | ----------- | --------------------------------------------------------------------- |
| `WithFlushInterval(d)`   | `50ms`      | Maximum time a low-rate delta waits.                                  |
| `WithBatchSize(n)`       | `256` bytes | Buffer size that triggers a synchronous flush.                        |
| `WithMaxPendingBytes(n)` | `64 KiB`    | Bound on buffered plus unacknowledged bytes.                          |
| `WithMaxRetries(n)`      | `2`         | Extra attempts per chunk/finalize request; negative disables retries. |
| `WithStreamConfig(cfg)`  | —           | Apply a `StreamConfig` in one option.                                 |

`Write`, `WriteBatch`, `Flush`, `Finalize`, `Abort` and `Close` are safe for concurrent use; only one chunk request is in flight per stream.

`Stats()` returns a snapshot without blocking writers:

```go
stats := stream.Stats()
log.Printf("buffered=%d pending=%d flushes=%d chunks=%d retries=%d lastErr=%q",
    stats.BufferedBytes, stats.PendingBytes, stats.Flushes,
    stats.Chunks, stats.Retries, stats.LastError)
```

`BufferedBytes` has been accepted by `Write` but is not staged yet; `PendingBytes` is a chunk in flight or awaiting retry. `Flushes` counts drain cycles that sent at least one chunk, `Chunks` counts accepted chunk requests, and `Retries` counts automatic request retries plus background flush retries scheduled after a failure. `LastError` is cleared by the next successful operation. `Finalize` always drains buffered deltas before posting the final content; `Close` and `Abort` discard buffers and wait for the background flusher to exit.

If a chunk request fails, its payload and sequence stay pending and are retried with the same `seq` by `Flush`, `Finalize` or the background flusher. Do not submit the same delta again after a retryable `Write` error: it is already buffered. `ErrStreamBackpressure` is the exception — that write was rejected and can be retried after `Flush`.

`Finalize` can be retried after an error. Once finalizing, `Write` and `Flush` return `ErrStreamClosed`. `Abort` removes the stream for connected clients; `Close` only stops local buffers and background work. Both stop the background flusher goroutine.
