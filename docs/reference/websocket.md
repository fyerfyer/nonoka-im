# WebSocket 协议

> 权威定义见 [api/im/v1/packet.proto](../../api/im/v1/packet.proto)。客户端与 Gateway 之间使用二进制 WebSocket 帧传输统一的 `Packet` Protobuf 消息。

## 1. 连接与认证

- Endpoint：`ws://<gateway>/ws`（demo 为 `ws://localhost:8000/ws`）。
- 连接建立后，客户端必须在 `gateway.auth_timeout`（默认 10s）内发送 `CMD_AUTH`。
- `CMD_AUTH` payload 为 `AuthRequest{token, device_id}`；成功后返回 `AuthResponse`。
- 未认证连接超时会被 policy violation 关闭。
- 同一账号可有多设备；`gateway.max_devices_per_user` 是跨 gateway 的账号级上限（Redis-backed）。
- `allowed_origins` 为空时允许所有 origin（开发默认）；生产必须显式配置。

## 2. Packet 结构

```protobuf
message Packet {
  Command cmd = 1;
  uint64 seq = 2;      // 请求-响应关联序号
  oneof payload {
    AuthRequest auth_req = 10;
    AuthResponse auth_resp = 11;
    SendMessageRequest send_req = 20;
    SendMessageReply send_reply = 21;
    PullRequest pull_req = 30;
    PullReply pull_reply = 31;
    AckRequest ack_req = 40;
    AckBatchRequest ack_batch_req = 41;
    NotifyBatch notify_batch = 51;
    ReadReceipt read_receipt = 60;
    DeliveryReceipt delivery_receipt = 70;
    SendReceipt send_receipt = 80;
    RecallRequest recall_req = 90;
    RecallNotice recall_notice = 100;
    BotStreamEvent bot_stream_event = 111;
    AgentRunEventBatch agent_run_event_batch = 112;
    ErrorResponse error = 99;
  }
}
```

`seq` 用于关联请求和响应；服务端推送事件不依赖客户端 `seq`。Payload 是 self-describing oneof，客户端按 `cmd` 解析。

## 3. 命令

| Command                     | 方向             | 说明                                                  |
| --------------------------- | ---------------- | ----------------------------------------------------- |
| `CMD_HEARTBEAT`             | 双向             | 心跳；服务端在 `heartbeat_timeout` 内未收到会关闭连接 |
| `CMD_AUTH`                  | client -> server | 认证                                                  |
| `CMD_PUBLISH`               | client -> server | 发送消息                                              |
| `CMD_PULL`                  | client -> server | 拉取离线/历史消息                                     |
| `CMD_ACK`                   | client -> server | 单条 ACK（手动/legacy）                               |
| `CMD_ACK_BATCH`             | client -> server | 批量 ACK                                              |
| `CMD_NOTIFY_BATCH`          | server -> client | 批量消息推送                                          |
| `CMD_READ_RECEIPT`          | 双向             | 已读回执                                              |
| `CMD_DELIVERY_RECEIPT`      | server -> client | 送达回执                                              |
| `CMD_SEND_RECEIPT`          | server -> client | 发送确认（`msg_id`/`topic_seq`）                      |
| `CMD_RECALL`                | 双向             | 撤回请求/通知                                         |
| `CMD_BOT_STREAM_EVENT`      | server -> client | 外部 bot ephemeral 流                                 |
| `CMD_AGENT_RUN_EVENT_BATCH` | server -> client | Agent run 事件批                                      |

旧的 `CMD_NOTIFY`（单消息）和 `CMD_AGENT_RUN_EVENT`（单事件）已移除。所有消息推送都使用 batch envelope；单条 P2P/system 消息就是只有一个元素的 batch。

## 4. 发送消息

客户端发送：

```text
Packet{cmd: CMD_PUBLISH, seq: n, payload: SendMessageRequest{
  topic, client_msg_id, msg_type, content, reply_msg_id?, ...
}}
```

Gateway 将消息投递到 Kafka（key=topic，`acks=all`）。Kafka 接受后，MsgWorker 分配 `topic_seq`/`msg_id` 并持久化，然后：

- 给发送方发 `CMD_SEND_RECEIPT`，包含 canonical `msg_id`、`topic_seq` 和状态。
- 给在线 recipient 发 `CMD_NOTIFY_BATCH`。
- 客户端 ACK 后，服务端按需产生 delivery receipt。

如果客户端在超时内没有收到 send receipt，用 HTTP `GET /v1/message/by-client-id` 修复，不要重复生成新的 `client_msg_id`。

## 5. 批量通知与 ACK

`CMD_NOTIFY_BATCH`：

```protobuf
message NotifyBatch {
  string topic = 1;
  repeated MessagePush messages = 2;
}
```

- Gateway 对每个 recipient 每个 batch 只发一个 frame。
- 一个 batch 可能包含同一 topic 的多条消息，按 `topic_seq` 升序。
- 客户端收到后回一个 `CMD_ACK_BATCH`，包含 `repeated AckRequest`。
- ACK 以 `(topic, topic_seq)` 定位；客户端不需要回传 `msg_id`。
- 群 ACK 会聚合，不会为每个 recipient 产生独立 delivery receipt。
- frame 上限：64 条消息或估算 1 MiB；超过由 app 在 RPC 前拆分。

`CMD_ACK` 仍保留给手动单条 ACK/legacy 客户端。

## 6. Pull 与 gap 恢复

`CMD_PULL` / `PullRequest` 支持按 topic、`after_seq`、limit 拉取。响应 `PullReply` 返回按 `topic_seq` 排序的消息。

客户端应该：

1. 记录每个 topic 的最后一个连续 `topic_seq`。
2. 收到 `CMD_NOTIFY_BATCH` 时检查 `topic_seq` 是否连续。
3. 发现 gap 时触发 pull，拉取缺失区间。
4. Pull 完成后继续处理实时推送。

群推送是 best-effort：慢消费者可能在 data lane 丢帧。持久消息仍在 MongoDB，pull 能恢复。不要因为一次丢帧就重建整条连接。

## 7. 回执

- `CMD_READ_RECEIPT`：客户端上报已读游标；服务端 CAS 更新 per-sender read cursor。
- `CMD_DELIVERY_RECEIPT`：在线接收端 ACK 后，服务端通知发送方。
- `CMD_SEND_RECEIPT`：发送方确认，包含 canonical `msg_id/topic_seq`。
- 未读数是实际存储消息计数，不是 `topic_seq` 相减；read receipt 和 HTTP mark-read 共用同一套游标规则。

## 8. 撤回

- 发送方按 `topic_seq` 发 `CMD_RECALL`。
- 服务端校验 `gateway.recall_window`（默认 120s）和发送者权限。
- 在线 P2P/群成员收到 `CMD_RECALL` / `RecallNotice`；离线客户端在 pull 历史时看到撤回状态。
- 当前授权模型是“发送方 + topic_seq”，不是管理员审计撤回。

## 9. Agent run 事件

`CMD_AGENT_RUN_EVENT_BATCH` 承载一个用户的一组有序 run 事件：

```protobuf
message AgentRunEventBatch {
  repeated AgentRunEvent events = 1;
}
```

- `(run_id, seq)` 是排序和去重键。
- Delta 是 transient，不持久化；最终回答仍通过普通 IM 消息送达，并用 `reply_msg_id` 关联。
- Heartbeat 事件的 `seq=0`，不推进 replay cursor。
- 重连时先 `GET /v1/agent-runs/{id}/events?afterSeq=` 回放，再订阅实时事件；SDK `RunStream` 已实现 replay + live + polling fallback。
- Redis 保存每个 run 最近 500 条事件（15m TTL）；更早的事件从 `agent_run_steps`/DB 读取。

## 10. External Bot stream

`CMD_BOT_STREAM_EVENT` 承载外部 bot 的 ephemeral 流：

- `stream_id` + `seq` 是排序键。
- `BOT_STREAM_STARTED` / `BOT_STREAM_DELTA` / `BOT_STREAM_FINAL` / `BOT_STREAM_ABORTED`。
- 流本身不持久化；`finalize` 后落成普通 IM 消息，用 `client_msg_id` 关联。
- 协议细节见 [bot-protocol.md](bot-protocol.md)。

## 11. 心跳、限流与背压

- 客户端按 `gateway.heartbeat_interval` 发 `CMD_HEARTBEAT`；服务端 `heartbeat_timeout` 内未收到会关闭连接。
- `gateway.msg_rate_limit` 限制 per-connection publish；超限返回 error packet，不断连接。
- `gateway.ack_rate_limit` 限制 ACK/read/pull；超限丢弃或返回 error。
- 每条连接分 control / stream / data 三条有界发送队列：
  - control：ACK/auth/heartbeat/receipt，最高优先级；
  - stream：Agent run event / bot stream；
  - data：`CMD_NOTIFY_BATCH`，受 frame 数和字节数限制。
- stream/data 慢消费者会丢帧并计数；持久消息仍可 pull。

## 12. 客户端实现建议

- 用单一读循环解码 Packet，不要把业务回调放在读循环里。
- 每个 topic 维护独立的发送/接收状态和 gap tracker。
- 断线重连后先拉 dispatch gateway（多网关），再重新认证、订阅、pull。
- 发送重试必须复用同一个 `client_msg_id`。
- 64 位 ID 按字符串处理，避免 JavaScript 精度丢失。
- Go SDK 已封装上述逻辑，见 [pkg/sdk/README.md](../../pkg/sdk/README.md)。
