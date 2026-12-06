# Prometheus 指标

> `/metrics` 是完整事实来源；本文只列最常用的指标和建议告警。指标名以 `nonoka_` 开头，标签可能随版本增加，但已有名字保持稳定。

## 1. 抓取

- Gateway：`http://<gateway>:8000/metrics`。
- MsgWorker：`METRICS_ADDR` 或 `observability.metrics_addr`，默认 `0.0.0.0:18001`；scale/perf 用 `9001`。
- AgentWorker：metrics `:8091`，health `:8090`。
- BotWorker：metrics `:8093`，health `:8092`。

`OBSERVABILITY_METRICS_TOKEN` 非空时，Prometheus 必须发送 `Authorization: Bearer <token>` 或 `X-Observability-Token`。token 保护 gateway 和 msgworker/agent-worker/bot-worker 的 `/metrics`；`/healthz` 和 `/readyz` 不需要 metrics token。

## 2. Gateway

| 指标                                        | 类型      | 说明                        |
| ------------------------------------------- | --------- | --------------------------- |
| `nonoka_gateway_active_connections`         | gauge     | 当前 WebSocket 连接数       |
| `nonoka_gateway_connections_total`          | counter   | 累计连接数                  |
| `nonoka_gateway_admission_rejected_total`   | counter   | admission 拒绝（按 reason） |
| `nonoka_gateway_messages_published_total`   | counter   | 接受到 Kafka 的消息         |
| `nonoka_gateway_messages_pushed_total`      | counter   | 推到客户端的消息            |
| `nonoka_gateway_publish_latency_seconds`    | histogram | publish 延迟                |
| `nonoka_gateway_push_latency_seconds`       | histogram | push 延迟                   |
| `nonoka_gateway_push_dropped_total`         | counter   | data lane 丢帧              |
| `nonoka_gateway_stream_dropped_total`       | counter   | stream lane 丢帧            |
| `nonoka_gateway_control_dropped_total`      | counter   | control lane 丢帧           |
| `nonoka_gateway_receipt_dropped_total`      | counter   | receipt 丢帧                |
| `nonoka_gateway_receipt_rate_limited_total` | counter   | ACK/read 限流               |
| `nonoka_gateway_shutdown_timeout_total`     | counter   | 关闭超时                    |

关键信号：`push_dropped`/`stream_dropped`/`control_dropped`/`receipt_dropped` 应长期为 0；`active_connections` 接近 `gateway.max_connections` 时需要扩容或限流。

## 3. MsgWorker

| 指标 | 类型 | 说明 |
| --- | --- | --- |
| `nonoka_msgworker_kafka_lag` | gauge | broker 侧 committed group lag（log-end − committed；无提交从 first offset 起算；每个副本都上报整组，查询用 `max()`） |
| `nonoka_msgworker_kafka_partition_lag{partition}` | gauge | 每个 partition 的 committed lag |
| `nonoka_msgworker_consumer_ready` | gauge | consumer 已 join 或已 fetch |
| `nonoka_msgworker_kafka_lag_last_success_age_seconds` | gauge | 最近一次成功 lag 查询的年龄 |
| `nonoka_msgworker_kafka_lag_lookup_errors_total` | counter | broker 侧 lag 查询失败 |
| `nonoka_msgworker_last_fetch_age_seconds` | gauge | 最近一次成功 fetch 的年龄 |
| `nonoka_msgworker_last_processed_age_seconds` | gauge | 最近一次终态处理（成功或安全 DLQ）的年龄 |
| `nonoka_msgworker_last_commit_age_seconds` | gauge | 最近一次成功 commit 的年龄 |
| `nonoka_msgworker_inflight_messages` | gauge | 已 dispatch、未到终态的消息 |
| `nonoka_msgworker_oldest_inflight_age_seconds` | gauge | 最老 in-flight 消息的年龄 |
| `nonoka_msgworker_commit_pending` | gauge | 已完成但尚未 commit 的消息 |
| `nonoka_msgworker_kafka_fetch_errors_total` | counter | 可重试的 fetch 错误 |
| `nonoka_msgworker_kafka_commit_failures_total` | counter | commit 失败次数 |
| `nonoka_msgworker_kafka_dlq_write_failures_total` | counter | DLQ 写入失败次数 |
| `nonoka_msgworker_messages_consumed_total` | counter | 消费消息 |
| `nonoka_msgworker_messages_processed_total` | counter | 成功处理 |
| `nonoka_msgworker_messages_duplicate_total` | counter | 重复消息 |
| `nonoka_msgworker_duplicate_receipt_repair_total` | counter | 重复写入的 receipt-only repair |
| `nonoka_msgworker_idempotency_conflict_total` | counter | 同 client id 不同 payload |
| `nonoka_msgworker_processing_latency_seconds` | histogram | 处理延迟 |
| `nonoka_msgworker_mongo_ops_total` | counter | Mongo 操作（按 op/result） |
| `nonoka_msgworker_kafka_transient_retry_total` | counter | 瞬时错误重试 |
| `nonoka_msgworker_kafka_dlq_total` | counter | 进入 DLQ |
| `nonoka_msgworker_kafka_dlq_replay_total` | counter | DLQ replay |
| `nonoka_msgworker_kafka_dlq_parked_total` | counter | replay 预算耗尽后 parked |
| `nonoka_msgworker_push_attempts_total` | counter | push 尝试 |
| `nonoka_msgworker_push_failed_total` | counter | push 失败 |
| `nonoka_msgworker_push_retry_total` | counter | push 重试 |
| `nonoka_msgworker_push_dropped_total` | counter | live push 丢弃 |
| `nonoka_msgworker_push_batch_total` | counter | batch push 次数 |
| `nonoka_msgworker_push_batch_size` | histogram | batch 大小 |
| `nonoka_msgworker_push_batch_fallbacks_total` | counter | BatchPushMessages fallback |
| `nonoka_msgworker_push_lane_total` | counter | lane 数 |
| `nonoka_msgworker_push_lane_users` | histogram | 每 lane 用户数 |
| `nonoka_msgworker_push_lane_seconds` | histogram | lane 延迟 |
| `nonoka_msgworker_push_lane_failures_total` | counter | lane 失败 |
| `nonoka_msgworker_conversation_pending_topics` | gauge | coalescer 待 flush topic |
| `nonoka_msgworker_conversation_updates_dropped_total` | counter | coalescer 丢弃 |
| `nonoka_msgworker_conversation_updates_flushed_total` | counter | coalescer flush |
| `nonoka_msgworker_conversation_flush_seconds` | histogram | flush 延迟 |
| `nonoka_msgworker_grpc_push_latency_seconds` | histogram | 到 gateway 的 gRPC push 延迟 |

## 4. Agent

| 指标 | 类型 | 说明 |
| --- | --- | --- |
| `nonoka_agent_queue_queued` / `nonoka_agent_queue_depth_by_class` | gauge | 队列深度 |
| `nonoka_agent_queue_oldest_age_seconds` / `..._by_class` | gauge | 最老 queued run 年龄 |
| `nonoka_agent_queue_wait_seconds` | histogram | 排队时间 |
| `nonoka_agent_worker_active_runs` / `worker_utilization` / `workers` | gauge | worker 使用率 |
| `nonoka_agent_worker_runs_total` / `run_duration_seconds` | counter/histogram | run 结果/延迟 |
| `nonoka_agent_worker_claim_batch_size` / `claim_batch_duration_seconds` | histogram | claim 批量 |
| `nonoka_agent_worker_starvation_total` | counter | 饥饿事件 |
| `nonoka_agent_worker_stale_runs_requeued_total` / `stale_runs_failed_total` | counter | sweeper 回收 |
| `nonoka_agent_worker_agent_running` | gauge | per-agent running |
| `nonoka_agent_schedule_heads` | gauge | fair scheduler heads |
| `nonoka_agent_tool_calls_total` / `tool_duration_seconds` | counter/histogram | 工具调用 |
| `nonoka_agent_tokens_total` / `estimated_cost_usd_total` | counter | token/cost |
| `nonoka_agent_provider_requests_total` / `provider_latency_seconds` | counter/histogram | provider |
| `nonoka_agent_provider_retries_total` / `provider_circuit_open` | counter/gauge | provider 重试/熔断 |
| `nonoka_agent_provider_inflight` / `provider_acquire_wait_seconds` | gauge/histogram | provider 并发/等待 |
| `nonoka_agent_mcp_calls_total` / `mcp_call_duration_seconds` | counter/histogram | MCP 调用 |
| `nonoka_agent_mcp_server_up` / `mcp_circuit_open` | gauge | MCP 健康/熔断 |
| `nonoka_agent_usage_buffer_pending` / `usage_buffer_flush_errors_total` / `usage_buffer_overflow_total` | gauge/counter | usage buffer |
| `nonoka_agent_runtime_cache_hits_total` / `entries` / `evictions_total` | counter/gauge | runtime cache |
| `nonoka_agent_maintenance_leader` / `last_success_timestamp` / `errors_total` | gauge/counter | 维护任务 |
| `nonoka_agent_approval_wait_seconds` | histogram | 审批等待 |
| `nonoka_agent_stream_events_total` | counter | stream 事件 |
| `nonoka_agent_outbox_pending` / `failed` / `oldest_pending_age_seconds` | gauge | Agent outbox |
| `nonoka_agent_retention_deleted_total` | counter | retention 删除 |

## 5. Search / DB pool

| 指标 | 类型 | 说明 |
| --- | --- | --- |
| `nonoka_search_index_pending` / `failed` / `oldest_pending_age_seconds` | gauge | 搜索索引 outbox |
| `nonoka_search_index_apply_failures_total` | counter | 索引应用失败 |
| `nonoka_db_pool_max_open_connections` / `open_connections` / `in_use_connections` / `idle_connections` | gauge | SQL pool |
| `nonoka_db_pool_wait_count_total` / `wait_duration_seconds_total` | counter | pool 等待 |

## 6. 建议告警

仓库自带规则在 [deploy/observability/alerts.yml](../../deploy/observability/alerts.yml)，覆盖：

- `NonokaMsgworkerConsumerStalled`：`max(kafka_lag) > 0`、`sum(increase(messages_processed_total[5m])) == 0` 且 `sum(consumer_ready) > 0` 持续 10m。
- `NonokaMsgworkerCommitStalled`：`max(commit_pending) > 0` 且 `max(last_commit_age_seconds) > 300` 持续 5m。
- `NonokaMsgworkerHandlerStalled`：`max(oldest_inflight_age_seconds) > 300` 持续 5m。
- `NonokaMsgworkerLagMetricsStale`：`max(kafka_lag_last_success_age_seconds) > 60` 持续 5m；lag 数据过期时不要据此重启。
- `NonokaMsgworkerDLQGrowth` / `NonokaMsgworkerDLQWriteStalled`：DLQ 增长或 DLQ 写入失败增长。
- `NonokaMsgworkerTransientRetryStorm`：5m 内 transient retry 超过 100。
- `NonokaGatewayDropsGrowing` / `NonokaGatewayShutdownTimeout`：drop 计数增长或 WebSocket drain 超时。
- `NonokaAgentQueueOldest` / `NonokaAgentStaleRequeue`：agent 队列变老或 stale run 被频繁 requeue。
- `NonokaDBPoolSaturated` / `NonokaDBPoolWaitGrowth`：SQL pool 使用率超过 90% 或 wait count 增长。
- `NonokaAgentOutboxFailed` / `NonokaAgentOutboxBacklogOld` / `NonokaSearchIndexFailed` / `NonokaSearchIndexBacklogOld`：outbox 和 search-index backlog。

`scripts/alert-rules-test.sh` 用 Python3 + PyYAML 解析规则并断言关键表达式，可在没有 Prometheus 的 CI 中运行。`scripts/msgworker-recover.sh` 的判定条件与上述前三条 msgworker 告警一致；恢复流程见 [../operations/observability.md](../operations/observability.md) 和 [../operations/kubernetes.md](../operations/kubernetes.md)。

建议再接入：

- `up{job=...} == 0` 和 `/readyz` 失败。
- `nonoka_msgworker_push_failed_total` / `push_dropped_total` 增长。
- `nonoka_agent_provider_circuit_open` / `mcp_circuit_open` 为 1。
- Kafka consumer group 不在 Stable，或 broker 侧 `kafka-consumer-groups.sh` 的 lag 与 `nonoka_msgworker_kafka_lag` 长期不一致。
- 告警规则要带上环境、服务和 topic/agent 标签，避免只按全局聚合。
