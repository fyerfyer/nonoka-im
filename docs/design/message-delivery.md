# 消息投递与可靠性

> Status: current。本文描述 IM 主链路的 ID、序列号、幂等、回执、撤回、pull 和群 fan-out 语义。

## 1. 问题

IM 主链路同时要求：

- 同一 topic 内消息顺序稳定，客户端可以按 `topic_seq` 检测 gap。
- 发送端在 Kafka 接受消息后得到明确确认；失败可以安全重试。
- 重复发送、重复投递和 Kafka rebalance 不能产生两个 canonical 消息。
- 在线推送可以 best-effort，但持久化消息和 pull 必须能恢复丢失的帧。
- 群消息在 1000 人规模下不能把 fan-out 放大成 O(N²) 的回执流量。

## 2. Topic 模型

| Topic               | 用途     | 授权             |
| ------------------- | -------- | ---------------- |
| `p2p_<uid1>_<uid2>` | 单聊     | 两个参与者可读写 |
| `grp_<groupId>`     | 群聊     | OpenFGA 群成员   |
| `sys_<uid>`         | 系统通知 | 只有该用户可读写 |

P2P/system topic 的 ACL 直接编码在 topic 名里，`internal/topic.AuthorizeDirect` 是共享规则；群 topic 以 OpenFGA 为唯一事实来源。搜索和 Agent 工具也必须先按 topic 授权，不能跨 topic 查询。

## 3. ID 与序列号

### `msg_id`

- 使用 Snowflake 生成，全局唯一。
- 生成器依赖 Redis node lease；lease 即将过期或丢失时 fail closed，避免两个进程复用同一个 node ID。
- 64 位值可能超过 JavaScript `2^53`，HTTP/protojson 和 Agent JSON 一律返回十进制字符串；Web/JS 客户端必须按字符串比较和存储。

### `topic_seq`

- 每个 topic 一条单调递增序列，是客户端排序、ACK、已读、撤回和 gap 检测的权威定位键。
- 生产使用 MongoDB 的 per-topic durable allocator：单条原子 pipeline update 预留下一个 seq 或一个 batch。
- P2P 每条消息分配一次；群消息每批分配一次，再在 batch 内递增。
- Redis `INCR` 只是测试、嵌入模式或旧版本 fallback；生产不能依赖 Redis 缓存 range，因为 Kafka rebalance 后低区间可能被复用。
- msgworker 启动时会把 `topic_seqs.max_seq` 抬到 `messages`、`inboxes`、`mention_inboxes` 的最高持久化 seq，再开始消费。这个 backfill 有 5 分钟上限，失败会阻止启动。
- 从旧版本升级时，必须先停掉所有旧 msgworker，再启动新版本：旧 worker 从 `im:seq:<topic>` 分配，新 worker 从 `topic_seqs` 分配，两套 allocator 并行会发出相同 seq。

### `client_msg_id`

- 客户端生成的幂等键，作用域是 `(user_id, client_msg_id)`。
- 与 MongoDB 唯一索引配合，重复发送返回同一个 canonical `msg_id/topic_seq`。
- 相同 `client_msg_id` 但 payload 不同是冲突，不是幂等重试；服务端返回 conflict，不产生第二条消息。

## 4. 发送路径

```text
Client
  -> WS CMD_PUBLISH (preferred)
  -> HTTP POST /v1/message/send (fallback)
  -> Gateway / service
  -> Kafka im-messages (key=topic, acks=all)
  -> msgworker keyed dispatcher
       -> dedup / allocate topic_seq / msg_id
       -> MongoDB message + inbox + agent outbox
       -> conversation summary
       -> push fan-out
  -> CMD_SEND_RECEIPT (msg_id/topic_seq)
  -> CMD_NOTIFY_BATCH / CMD_ACK_BATCH
```

- Gateway 默认同步 producer：Kafka `acks=all` 后才向客户端确认接受。
- 客户端断线或没收到 send receipt 时，用 `GET /v1/message/by-client-id/{clientMsgId}` 修复，而不是扫描 pull 页。
- SDK 的 `Messages.Send` 优先走已认证 WebSocket；WebSocket 不可用时回退 HTTP。
- `Messages.SendBatch` 在同一个 `Send` 路径上做有界 pipeline，保持每项稳定 `client_msg_id`，不改变单连接写锁。

## 5. 幂等与去重

- `client_msg_id` + MongoDB 唯一索引是幂等边界。
- 重复写入不会产生第二条消息；服务端读取已有行并修复为同一个 canonical `msg_id/topic_seq`。
- 重复写入只发 receipt-only repair，不会再次 fan-out 给 recipient。
- Kafka consumer 使用显式 commit：handler 成功或消息安全进入 DLQ 后才提交 offset；commit 失败会保留 pending offset，后续 batch 不能隐式跳过。
- 瞬时依赖错误（DB/broker timeout）按 `transient_max_retries` 一直重试到依赖恢复；只有 poison message 进入 DLQ。

## 6. 回执

| 回执 | 触发 | 语义 |
| --- | --- | --- |
| Send receipt | 消息被 Kafka 接受并分配 `msg_id/topic_seq` | 发送端确认，可据此更新本地消息状态 |
| Delivery receipt | 在线接收端 ACK | best-effort 送达提示；P2P/system 更新 inbox |
| Read receipt | 客户端上报已读游标 | CAS 更新 per-sender read cursor；未读数是存储消息计数，不是 seq 相减 |

- ACK/已读回执以 `(topic, topic_seq)` 为权威定位键；客户端不需要回传 `msg_id`。
- 群 ACK 会聚合：每个 gateway 每个 `(topic, topic_seq)` 最多发一个 delivery receipt，避免 1000 人群产生 O(N²) 回执。
- 未读数按实际存储消息计数；read receipt 用 CAS 游标，HTTP 和 WS 共用同一套规则。

## 7. 撤回

- 发送方按 `topic_seq` 撤回；服务端再次校验窗口和发送者权限。
- 默认窗口 `gateway.recall_window`（120s）。
- 在线 P2P 和群成员收到 Recall Notice；离线客户端在 pull 历史时看到撤回状态。
- 当前授权模型是“发送方 + topic_seq”，不是管理员审计撤回。

## 8. Pull、gap 与重连

- 客户端用 `CMD_PULL` 或 HTTP pull 拉取离线/历史消息；结果按 `topic_seq` 排序。
- 客户端按 `topic_seq` 检测 gap；发现 gap 时触发 pull，而不是无限重试 WebSocket。
- 群推送是 best-effort：Gateway data lane 有 frame/字节上限，慢消费者会丢帧并计数；持久消息仍可通过 pull 恢复。
- SDK 维护有界 gap tracker（4096 topics，LRU）；它只是 best-effort 检测器，不是应用消息存储。
- RunStream 的重连回放是另一条路径：`GET /v1/agent-runs/{id}/events?afterSeq=` + WebSocket 实时事件，按 `(runID, seq)` 去重。

## 9. 群 fan-out 与背压

- 同一 topic 的群消息可以 drain 成一个内部 `PushService/BatchPushMessages` RPC。
- 1000 人群默认按 recipient hash 拆成 4 条有序 lane；一个用户固定映射到一条 lane，所以 per-user `topic_seq` 顺序不变。
- 每条连接 data lane 同时受 frame 数和字节数限制；batch frame 可能接近 1 MiB，不能只按 frame 数限流。
- msgworker push shard queue 有界；队列满时 live push 被丢弃并计数，持久消息仍可 pull。
- 详细协议和实测结果见 [hot-group-fanout.md](hot-group-fanout.md) 与 [../benchmarks/reports/2026-12-perf-gates.md](../benchmarks/reports/2026-12-perf-gates.md)。

## 10. 失败模式

| 失败                     | 行为                                                                   |
| ------------------------ | ---------------------------------------------------------------------- |
| Kafka 暂时不可用         | Gateway 同步 producer 失败；客户端可重试；msgworker 对瞬时错误持续重试 |
| MongoDB 暂时不可用       | msgworker 不 commit offset，恢复后重放；不丢持久化消息                 |
| Redis 丢失               | 客户端重新认证；已持久化消息不丢；运行中 run 的 replay 可能丢失        |
| Gateway 崩溃             | 连接断开；客户端重连并 pull/gap 恢复；Kafka 中未消费消息仍在           |
| msgworker 崩溃/rebalance | Kafka 重新分配分区；启动 backfill 防止 seq 回退                        |
| 重复发送                 | `client_msg_id` 幂等；receipt-only repair，不二次 fan-out              |
| poison message           | 本地重试后进入 `<topic>-dlq`；DLQ replayer 只自动重放 transient 类     |
| 慢消费者                 | data/stream lane 丢帧并计数；持久消息仍可 pull                         |

## 11. 不变量

- 同一 topic 内，客户端观察到的 `topic_seq` 单调递增；不同 topic 之间没有顺序关系。
- 一个 `client_msg_id` 最多对应一条 canonical 消息。
- 生产 `topic_seq` 不复用、不回退；Redis fallback 不能用于多 writer 生产部署。
- Kafka offset 只在 handler 成功或消息安全进入 DLQ 后提交。
- 群 ACK 不产生 per-recipient 回执风暴。
- 所有搜索/Agent 读取必须先按 topic 授权。

## 12. 非目标

- 不提供 exactly-once 的端到端投递；在线推送是 at-least-once/best-effort，持久化和 pull 是恢复手段。
- 不保证跨 topic 全局顺序。
- 不把 Redis 当作消息正文或 topic sequence 的权威存储。
- 不在本阶段实现多租户 cell 路由或跨集群复制。
