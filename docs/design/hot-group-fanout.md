# 群消息 fan-out：协议批量与有序 lane

> Status: current。本文记录 1000 人群消息从持久化到推送的设计、不变量和压测方法。历史数字在 [../benchmarks/reports/2026-12-perf-gates.md](../benchmarks/reports/2026-12-perf-gates.md)。

## 1. 问题

1000 人群、100 msg/s 会产生 100k 逻辑 push/s。旧链路有三个独立的成本放大器：

1. 一个 Kafka key（topic）只有一个 consumer lane。持久化顺序需要这样，但同一个 lane 也驱动了 fan-out。
2. Gateway 对每条消息、每个 recipient 发一个 WebSocket frame；100k push/s 就是 100k 次 frame 写、100k 次客户端解析和 100k 个 ACK。
3. Conversation summary 在每次 coalescer flush 时对每个成员做 O(members) PostgreSQL UPSERT，每个成员 12 个 bind 参数。

单纯增加 Kafka partition 不能解决 hot key：给 topic key 加盐会破坏 `topic_seq` 顺序，或者需要第二个 sequencer；100 msg/s 时单 partition 不是瓶颈。正确的方向是让单 key 的工作更便宜，并把投递从持久化中解耦。

## 2. 投递契约

- `topic_seq` 由每个 topic 的一条有序 lane 分配并持久化。
- 一批已持久化的群消息通过一条或多条**有序投递 lane** 发送；用户按 user ID 固定映射到一条 lane。
- chunk 和 batch 顺序处理；lane 只切分一个 chunk 的 recipient 集合。因此即使用户分布在多条并发 lane 上，单个用户观察到的 `topic_seq` 仍然有序。
- 投递是 at-least-once / best-effort for live sockets。丢失或失败的 push 由 pull / gap sync 恢复；群消息没有 per-recipient 重试风暴。
- Gateway 对每个 recipient 每个 batch 只发一个 `CMD_NOTIFY_BATCH` frame；客户端每个 frame 回一个 `CMD_ACK_BATCH`。Gateway 对每个 `(topic, seq)` 只认第一个 ACK 作为 delivery receipt，所以 1000 个 recipient ACK 不会产生 1000 个 receipt。

## 3. 协议

`api/im/v1/packet.proto` 新增：

- `CMD_NOTIFY_BATCH = 13`，payload `NotifyBatch { topic, repeated MessagePush }`。
- `CMD_ACK_BATCH = 14`，payload `AckBatchRequest { repeated AckRequest }`。

旧的单消息 `CMD_NOTIFY` enum value/payload 已移除。所有消息推送（包括单条 P2P/system）都使用 batch envelope，只有一条元素。`CMD_ACK` 仍保留给手动单条 ACK。

## 4. 消息流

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

## 5. 配置

| Key                                     | 含义                                          | scale/perf |
| --------------------------------------- | --------------------------------------------- | ---------- |
| `msgworker.group_batch_size`            | 一次 Mongo insert 最多持久化的同 topic 消息数 | 32         |
| `msgworker.group_fanout_lanes`          | 每个 chunk 的最大有序投递 lane 数             | 4          |
| `msgworker.group_fanout_min_users`      | 增加 lane 前每条 lane 的最小 recipient 数     | 250        |
| `msgworker.conversation_flush_interval` | coalesced summary 的 flush 间隔               | 1s         |

1000 人群因此使用 4 条 ~250 人的 lane；100 人群自动使用 1 条 lane。

## 6. 背压与内存

- 每条连接的 data lane 同时受 1024 frame 和 4 MiB 字节数限制。一个 batch frame 可能接近 1 MiB，只按 frame 数限制会允许过多 per-connection 内存。
- msgworker push shard queue 有界；队列满时 live push 丢弃并计数，持久消息仍可 pull。
- Gateway 拒绝超过 64 条消息或估算超过 1 MiB 的 batch；app 在 RPC 前按数量和字节拆分。

## 7. Conversation summary

`ConversationCoalescer.EnqueueBatch` 把一个群 batch 折叠成一个 pending topic entry。data layer flush 时用 `unnest()` 数组构造一条 PostgreSQL statement（无论多少成员都是 9 个 bind 参数），而不是每个成员 12 个参数的 `VALUES` 行。该 statement 保持：

- `last_seq`/preview 单调；
- 同一个 seq 的重复 flush 不重复计数；
- read receipt 之后 unread 不会复活；
- 一个 batch 包含多个 sender 时保留 per-sender read cursor。

旧的 per-message UPSERT 只保留给没有 coalescer 的测试/嵌入模式作为同步 fallback。

## 8. 压测方法

使用 lean perf stack，不要用完整 demo stack（web、agent、bot、Meilisearch、Jaeger 会竞争同一批 12 vCPU）：

```bash
make demo-perf
DURATION=30s WARMUP=5s COOLDOWN=10s SCENARIOS=ack-50k PROFILE=1 \
  ./scripts/perf-gates.sh
DURATION=30s WARMUP=5s COOLDOWN=10s SCENARIOS=ack-100k PROFILE=1 \
  SKIP_SETUP=1 ./scripts/perf-gates.sh
```

Gate 检查 scheduled fan-out、gateway push delta、publish ACK ratio、zero drops/DLQ 和 Kafka lag。`PROFILE=1` 时 CPU profile 和 cgroup `cpu.stat` 写到 report 目录。

完整 runbook 见 [../benchmarks/perf-gates.md](../benchmarks/perf-gates.md)；2026-12 的实测结果和原始报告链接见 [../benchmarks/reports/2026-12-perf-gates.md](../benchmarks/reports/2026-12-perf-gates.md)。

## 9. 不解决什么

- P2P MongoDB majority write 容量是独立的存储问题。
- 多 gateway HA/failover 是独立阶段。
- 百万级成员的大群需要 lazy delivery（只推活跃 viewer）和/或独立 fan-out service；1000 人不需要。
