# 设计文档

这里解释“为什么这样设计”和“实现必须满足哪些不变量”，不是 API 参考。代码行为变化时，先更新对应设计文档，再改实现。

| 文档 | 内容 |
| --- | --- |
| [guarantees-and-limits.md](guarantees-and-limits.md) | 数据归属/一致性、投递语义、故障模型、容量边界和非目标 |
| [known-limitations.md](known-limitations.md) | Kafka consumer/commit tracker、gateway readiness、bot/PeerBus/coalescer 等已知限制和人工恢复边界 |
| [message-delivery.md](message-delivery.md) | topic/seq/msg_id、幂等、回执、撤回、pull/gap、消息可靠性 |
| [hot-group-fanout.md](hot-group-fanout.md) | 群消息批量持久化、`CMD_NOTIFY_BATCH` / `CMD_ACK_BATCH`、有序 lane、会话摘要 |
| [agent-runtime.md](agent-runtime.md) | model catalog、run 生命周期、claim、审批、工具/MCP/Skill、stream/replay、配额 |
| [agent-scheduling.md](agent-scheduling.md) | run class、公平队列、per-agent 并发、饥饿保护 |
| [search.md](search.md) | MongoDB fallback、Meilisearch、自定义 SearchIndex、索引 outbox |

写设计文档时：

- 开头写 `> Status: current` 或 `> Status: implemented (YYYY-MM)`。
- 明确问题、目标、非目标、关键决策、不变量、失败模式和回滚方式。
- 不要在 current 设计文档里堆 benchmark 数字；数字放 `docs/benchmarks/reports/`。
- 被取代的设计移到 `docs/archive/`，并在顶部标注历史状态。
