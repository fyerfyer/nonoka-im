# Nonoka External Bot Protocol v1

> Status: **stable v1**。这是外部 Bot 的线上协议规范，正文保留英文以避免翻译歧义。中文入口见 [../README.md](../README.md)，Bot 运行时实现见 [../../pkg/botsdk/README.md](../../pkg/botsdk/README.md)。

Additive fields may be introduced without a version bump; breaking changes require a new protocol version.

Nonoka bots are external services. A bot owns a dedicated bot user in the IM graph, receives message events from Nonoka, and replies through the bot HTTP API. Bots never receive provider credentials and never run inside the Nonoka process.

The protocol has three independent parts:

1. **Bot credentials** — a long-lived bot token used for outbound API calls.
2. **Event delivery** — signed HTTP webhooks (the only transport in v1; the envelope is transport-neutral so a socket mode can be added later).
3. **Bot actions** — send a message, stream a reply, read receipts and history.

All examples use JSON. All 64-bit identifiers are encoded as JSON strings to avoid precision loss in JavaScript clients.

---

## 1. Bot identity and tokens

A bot is created by a Nonoka user. Creation also creates a bot user (`users.is_bot = true`) with a stable numeric user ID. The bot user is the sender of every message the bot posts.

Token format:

```text
nb_<prefix>_<secret>
```

- `prefix` is a short public identifier shown in the console.
- `secret` is 32 random bytes encoded with base64url.
- The server stores only `SHA-256(secret)` and the prefix.
- A token is shown exactly once, at creation or rotation.
- A token can be revoked immediately.
- Every request uses `Authorization: Bearer nb_...`.

Token scopes currently: `bot:send`, `bot:read`.

---

## 2. Webhook event envelope

```json
{
  "spec_version": "1",
  "id": "evt_01JABCDEF...",
  "type": "message.mention",
  "created_at": "2026-11-26T09:00:00.123Z",
  "bot": {
    "id": "12",
    "user_id": "345",
    "name": "Support Bot"
  },
  "data": {
    "message": {
      "id": "987654321",
      "topic": "grp_abc",
      "topic_seq": "42",
      "type": "text",
      "content": "@support_bot how do I export?",
      "sender": {
        "id": "7",
        "username": "alice",
        "is_bot": false
      },
      "mentions": [{ "id": "345", "username": "support_bot" }],
      "created_at": "2026-11-26T08:59:59Z"
    },
    "conversation": {
      "topic": "grp_abc",
      "type": "group"
    }
  }
}
```

### Event types

| Type               | Meaning                                            |
| ------------------ | -------------------------------------------------- |
| `message.mention`  | The bot was @mentioned in a group topic.           |
| `message.direct`   | A human sent a P2P message to the bot.             |
| `webhook.test`     | Synthetic event triggered from the console or API. |
| `message.created`  | Reserved. Not emitted in v1.                       |
| `message.recalled` | Reserved. Not emitted in v1.                       |

A bot never receives its own messages, and a `message.created` subscription is not part of v1. This keeps event volume bounded and avoids accidental loops.

### Delivery headers

Nonoka uses the [Standard Webhooks](https://www.standardwebhooks.com/) header scheme:

```http
webhook-id: evt_01JABCDEF...
webhook-timestamp: 1790000000
webhook-signature: v1,<base64 HMAC-SHA256>
webhook-attempt: 1
content-type: application/json
user-agent: Nonoka-Webhook/1
```

The signature is computed over the raw request body:

```text
{webhook-id}.{webhook-timestamp}.{raw_body}
```

using HMAC-SHA256 and the endpoint secret. The secret is shown once as `whsec_<base64>`; the HMAC key is the base64-decoded value. A fresh timestamp and signature are generated for every attempt.

Receivers must:

1. Verify the signature against the raw body (before JSON parsing).
2. Reject timestamps older or newer than five minutes.
3. Deduplicate by `webhook-id` (stable across retries).
4. Return a 2xx response within five seconds.

### Response and retry semantics

| Response                              | Behavior                                          |
| ------------------------------------- | ------------------------------------------------- |
| `2xx`                                 | Delivered.                                        |
| `410 Gone`                            | Endpoint is disabled immediately.                 |
| `429`                                 | Retried after `Retry-After` (capped at one hour). |
| `3xx`                                 | Treated as failure; redirects are not followed.   |
| Other non-2xx, timeout, network error | Retried.                                          |

Retry schedule (with jitter):

```text
0s, 5s, 5m, 30m, 2h, 5h, 10h, 20h
```

After the final attempt the delivery is marked `failed`. Failed deliveries stay visible in the console and can be replayed.

### Ordering

Delivery is at-least-once and ordering is best-effort. Consumers that care about order should sort by `message.topic_seq` per topic. A webhook handler must be safe to run twice for the same `webhook-id`.

### Limits

- Request timeout: 5 seconds.
- Maximum request body: 256 KB.
- Webhook URL must use HTTPS in production.
- Private, loopback, link-local and metadata addresses are blocked by default. Self-hosted deployments can explicitly allow private networks.
- Webhook URLs must not contain credentials or fragments.

---

## 3. Bot actions API

All endpoints below require a bot token.

### Identify the bot

```http
GET /v1/bot/me
```

```json
{
  "bot": {
    "id": "12",
    "user_id": "345",
    "username": "support_bot",
    "name": "Support Bot"
  }
}
```

### Send a text message

```http
POST /v1/bot/messages
Authorization: Bearer nb_...
Content-Type: application/json

{
  "topic": "grp_abc",
  "client_msg_id": "support-reply-0001",
  "content": "Use the export button in the top right.",
  "mentioned_user_ids": ["7"]
}
```

`client_msg_id` is the idempotency key. If omitted the server generates one and returns it. Retrying with the same key never creates a second message.

Response:

```http
202 Accepted
```

```json
{
  "client_msg_id": "support-reply-0001",
  "accepted_at": "2026-11-26T09:00:01Z"
}
```

### Resolve a send receipt

The HTTP send path is asynchronous. To obtain the durable `message_id` and `topic_seq`, poll:

```http
GET /v1/bot/messages/by-client-id/support-reply-0001?topic=grp_abc&wait=3s
```

- `200` when persisted.
- `202` when still pending.
- `404` when unknown or not visible to the bot.

`wait` is a hint (maximum 10 seconds). Servers return `202` early when their request budget is exhausted; SDKs should poll again.

```json
{
  "message_id": "987654322",
  "topic": "grp_abc",
  "topic_seq": "43",
  "client_msg_id": "support-reply-0001",
  "created_at": "2026-11-26T09:00:01Z"
}
```

### Read history

```http
GET /v1/bot/messages?topic=grp_abc&limit=50&before_seq=43
```

History is topic-scoped and authorized against the bot user. The bot cannot read a topic it is not a member of.

### Streaming replies

Streaming is ephemeral: clients receive deltas over the realtime channel, and the final answer is persisted as a normal IM message. Deltas are never stored in MongoDB and are not replayed after a reconnect.

Create a stream:

```http
POST /v1/bot/streams
{
  "topic": "grp_abc",
  "client_msg_id": "stream-0001"
}
```

```json
{
  "stream_id": "bst_...",
  "expires_at": "2026-11-26T09:10:00Z"
}
```

Append deltas. `seq` starts at 1 and must increase. Duplicate or older sequences are ignored:

```http
POST /v1/bot/streams/bst_.../chunks
{ "seq": 1, "delta": "Here " }

POST /v1/bot/streams/bst_.../chunks
{ "seq": 2, "delta": "is the answer." }
```

Finalize with the complete final text:

```http
POST /v1/bot/streams/bst_.../finalize
{ "content": "Here is the answer." }
```

```json
{
  "client_msg_id": "stream-0001",
  "accepted_at": "2026-11-26T09:00:02Z"
}
```

Abort:

```http
DELETE /v1/bot/streams/bst_...
```

Rules:

- Only the bot that created the stream can append or finalize.
- A stream expires after 10 minutes.
- Maximum accumulated text: 64 KB; maximum 2000 chunks.
- `finalize` is idempotent. Repeating it returns the same accepted result and never creates a second message.
- If a stream expired, the API returns `410 STREAM_EXPIRED`. SDKs should fall back to a normal `POST /v1/bot/messages` using the same `client_msg_id`.
- Chunk calls are rate limited (default 20/s per stream). SDKs should coalesce deltas (for example every 50–100 ms or 256 bytes).

The realtime wire event delivered to IM clients is:

```json
{
  "type": "bot_stream",
  "stream_id": "bst_...",
  "seq": "2",
  "event": "delta",
  "topic": "grp_abc",
  "bot_user_id": "345",
  "bot_id": "12",
  "delta": "is the answer.",
  "client_msg_id": "stream-0001"
}
```

Event values: `started`, `delta`, `final`, `aborted`.

---

## 4. Error envelope

```json
{
  "code": "RATE_LIMITED",
  "message": "too many requests, please try again later",
  "retryable": true,
  "retryAfterMs": 1000,
  "requestId": "..."
}
```

Stable codes:

| Code                   | HTTP | Meaning                                     |
| ---------------------- | ---- | ------------------------------------------- |
| `INVALID_REQUEST`      | 400  | Malformed body or missing field.            |
| `INVALID_BOT_TOKEN`    | 401  | Token missing, unknown, expired or revoked. |
| `BOT_DISABLED`         | 403  | Bot is disabled.                            |
| `TOPIC_FORBIDDEN`      | 403  | Bot is not a participant in the topic.      |
| `NOT_FOUND`            | 404  | Bot, stream or message not found.           |
| `STREAM_EXPIRED`       | 410  | Stream TTL elapsed or already closed.       |
| `MESSAGE_TOO_LARGE`    | 413  | Message exceeds 64 KB.                      |
| `RATE_LIMITED`         | 429  | Token or stream rate limit exceeded.        |
| `DELIVERY_UNAVAILABLE` | 503  | IM write path is unavailable.               |

---

## 5. Security notes

- Bot tokens are bearer credentials. Store them in a secret manager, never in source control or browser code.
- Webhook endpoints must verify the signature on every request and reject replayed timestamps.
- Nonoka never includes bot tokens in webhook payloads or logs.
- Webhook URLs are checked against an SSRF guard at registration and at connection time (to prevent DNS rebinding).
- Delivery logs store status codes and short error messages. They never store message bodies, tokens or webhook secrets.

---

## 6. Language examples

Python (webhook verification):

```python
import base64, hashlib, hmac, time

def verify(secret: str, headers, raw_body: bytes) -> bool:
    wid = headers["webhook-id"]
    ts = headers["webhook-timestamp"]
    if abs(time.time() - int(ts)) > 300:
        return False
    key = base64.b64decode(secret.removeprefix("whsec_"))
    expected = hmac.new(key, f"{wid}.{ts}.".encode() + raw_body, hashlib.sha256).digest()
    got = headers["webhook-signature"].split(",", 1)[1]
    return hmac.compare_digest(expected, base64.b64decode(got))
```

Node (send a reply):

```js
await fetch(`${baseUrl}/v1/bot/messages`, {
  method: "POST",
  headers: {
    Authorization: `Bearer ${process.env.NONOKA_BOT_TOKEN}`,
    "Content-Type": "application/json",
  },
  body: JSON.stringify({
    topic,
    client_msg_id: crypto.randomUUID(),
    content: "Hello from Node",
  }),
});
```

No official Python or Node SDK is provided. The HTTP contract in this document is the supported interface.
