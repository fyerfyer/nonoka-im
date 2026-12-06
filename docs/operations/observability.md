# 可观测性

本文覆盖健康检查、metrics、tracing、告警、pprof 和日志。指标清单见 [../reference/metrics.md](../reference/metrics.md)。

## 1. 健康检查

| 进程 | Liveness | Readiness | 说明 |
| --- | --- | --- | --- |
| `nonoka-im` gateway | `/healthz` | `/readyz` | readiness 检查 Redis routing 依赖；drain 期间返回 503；Compose healthcheck 用 `/healthz` |
| `msgworker` | `/healthz` | `/readyz` | readiness 检查 Kafka consumer 首次读取、PostgreSQL、MongoDB |
| `agent-worker` | `/healthz` | `/readyz` | readiness 检查 Kafka、PostgreSQL、MongoDB |
| `bot-worker` | `/healthz` | `/readyz` | readiness 检查 Kafka、PostgreSQL、MongoDB |
| OpenFGA | `/healthz` | — | distroless 镜像，Compose 用一次性 barrier 轮询 |

```bash
curl -fsS http://127.0.0.1:8000/healthz
curl -fsS http://127.0.0.1:8000/readyz
docker compose -f docker-compose.yml exec msgworker wget -qO- http://127.0.0.1:18001/readyz
```

`/healthz` 和 `/readyz` 故意做得很便宜，不需要 metrics token。不要把 readiness 做成深度 DB 查询；当前实现只做 ping/consumer ready 检查。Kubernetes 下 gateway 收到 SIGTERM 后会先让 readiness 返回 503，再排空 WebSocket；终止顺序见 [kubernetes.md](kubernetes.md)。

## 2. Metrics

- Gateway：`http://<gateway>:8000/metrics`。
- MsgWorker：`METRICS_ADDR` 或 `observability.metrics_addr`，默认 `0.0.0.0:18001`；scale/perf 用 `9001`。
- AgentWorker：`:8091`；BotWorker：`:8093`。

`OBSERVABILITY_METRICS_TOKEN` 非空时，Prometheus 必须带 `Authorization: Bearer <token>` 或 `X-Observability-Token`。token 保护作用于 gateway `/metrics` 和 msgworker/agent-worker/bot-worker 的 probe `/metrics`，不影响 `/healthz`、`/readyz` 和 pprof（pprof 使用 `OBSERVABILITY_PPROF_TOKEN`）。

关键面板建议：

- Gateway：active connections、publish/push latency、drop counters、admission rejected、shutdown timeout。
- MsgWorker：broker 侧 committed group lag（`max(nonoka_msgworker_kafka_lag)`）、partition lag、processed、DLQ、push attempts/failures/drops、conversation pending、push lane。
- MsgWorker 进度：`consumer_ready`、`last_fetch/processed/commit_age_seconds`、`inflight_messages`、`oldest_inflight_age_seconds`、`commit_pending`、`kafka_commit_failures_total`、`kafka_dlq_write_failures_total`。
- Agent：queue depth/oldest age by class、active runs、claim batch、starvation、provider latency/429、MCP circuit、usage buffer、outbox。
- Search：index pending/failed/oldest age。
- DB：pool in-use/wait count/duration。

完整指标名见 [../reference/metrics.md](../reference/metrics.md)。

## 3. Tracing

- 所有长运行进程支持 OTLP trace；`observability.otlp_traces_endpoint` 为空时关闭。
- demo 默认发往 Jaeger：UI <http://localhost:16686>，OTLP HTTP `:4318`。
- HTTP/gRPC/Kafka producer/consumer 会传播 trace context；Agent run detail 提供 trace link。
- 生产建议采样率按流量调整；不要把 trace 当审计日志，审计在 `audit_events`。

## 4. 告警

仓库自带 Prometheus 规则：[deploy/observability/alerts.yml](../../deploy/observability/alerts.yml)。覆盖 msgworker consumer/commit/handler stall、lag 指标过期、DLQ 增长/写入失败、transient retry storm、gateway drop/shutdown、agent queue/stale requeue、DB pool 饱和/等待增长，以及 Agent outbox 和 search-index backlog。

`scripts/alert-rules-test.sh` 只依赖 python3 + PyYAML，解析规则并断言关键表达式；CI 可以不带 Prometheus 运行。

### 4.1 msgworker 消费停滞 runbook

先确认是“真的停滞”，不是 lag 指标过期或依赖恢复中的正常重试：

1. 查告警：`NonokaMsgworkerConsumerStalled` 要求 lag > 0、5m 内 processed 不增长、至少一个 consumer ready；`NonokaMsgworkerCommitStalled` 看 `commit_pending` 和 `last_commit_age_seconds`；`NonokaMsgworkerHandlerStalled` 看 `oldest_inflight_age_seconds`。
2. 查 `nonoka_msgworker_kafka_lag_last_success_age_seconds`。超过 60s 时 lag 不可信，先修 Kafka coordinator/网络，不要重启。
3. 查 `kafka_transient_retry_total` 和 `kafka_dlq_write_failures_total` 是否在增长。transient retry 增长说明 Mongo/Postgres/Redis/OpenFGA 仍在恢复，重启会打断 in-flight 并放大重复处理窗口；DLQ 写失败会阻塞 source partition，应先修 DLQ topic/broker。
4. 查 `/readyz`、Pod 日志、Mongo/Postgres 延迟和 goroutine profile（`/debug/pprof/goroutine`，需 `OBSERVABILITY_PPROF_TOKEN`）。
5. 确认没有旧版本 Pod、错误 consumer group 或重复的 msgworker Deployment 同时在跑。

确认满足恢复条件后，使用有界恢复脚本（默认 dry-run）：

```bash
# 采样 3 次，只输出判定，不改集群
./scripts/msgworker-recover.sh

# 显式执行：写 Deployment 注解 -> rollout restart -> rollout status
./scripts/msgworker-recover.sh --execute

# 记录审计并调整冷却/预算
./scripts/msgworker-recover.sh --execute --audit-file /tmp/msgworker-recover.log \
  --cooldown 1800 --max-restarts 3
```

判定条件（全部基于每个 ready Pod 的 `/metrics`，取 3 个样本）：

- fetch stall：`max(kafka_lag) > 0` 且 `sum(messages_processed_total)` 不增长。
- commit stall：`max(commit_pending) > 0` 且 `max(last_commit_age_seconds) > 300`。
- handler stall：`max(inflight_messages) > 0` 且 `max(oldest_inflight_age_seconds) > 300`。

安全跳过：没有 ready Pod、lag 数据超过 `LAG_STALE_SECONDS`（默认 120s）、transient retry 或 DLQ 写失败计数增长、30m 冷却未过、6h 内已重启 3 次。脚本把 `nonoka.im/last-recovery-at`（Unix 秒）和 `nonoka.im/recovery-count` 写在 Deployment 注解上；它不修改 Kafka offset、消息持久化、排序或 fan-out。token 保护的 metrics 用 `METRICS_TOKEN` 传入，脚本通过 `kubectl exec` + `wget` 带 Authorization 读取。无 token 时脚本先试 apiserver 的 pod proxy；如果 NetworkPolicy 允许 kubelet 探针但挡住 apiserver→pod，会自动回退到 `kubectl exec`（需要 pods/exec RBAC）。

若脚本拒绝恢复而告警持续，按 [troubleshooting.md](troubleshooting.md) 的 Kafka 段落继续排查；不要用删除 Pod 或清空 consumer group offset 的方式“修复” lag。

## 5. pprof

Gateway HTTP server 提供 `/debug/pprof/*`。生产必须：

- 设置 `OBSERVABILITY_PPROF_TOKEN`，或
- 设置 `OBSERVABILITY_PPROF_DISABLED=1`。

`NONOKA_ENV=production` 会拒绝未保护且未禁用的 pprof。抓 profile：

```bash
PROFILE=1 ./scripts/perf-gates.sh
```

或在受控环境手动：

```bash
curl -H "Authorization: Bearer $OBSERVABILITY_PPROF_TOKEN" \
  "http://127.0.0.1:8000/debug/pprof/profile?seconds=30" -o cpu.pprof
```

pprof 是排障工具，不要在高负载生产环境长时间开启。

## 6. 日志

- `LOG_LEVEL`：`debug` / `info` / `warn` / `error`；默认 `info`。
- `debug` 会打印 per-message/per-RPC 日志，在 gateway/msgworker fan-out 场景非常昂贵；只在短时排障时开启，之后恢复。
- 日志包含 request id / trace id / user id / topic 等字段；不要记录 prompt、消息正文、provider key、token。
- 审计事件在 `audit_events`，不是日志。

```bash
docker compose -f docker-compose.yml logs -f nonoka-im msgworker agent-worker bot-worker
docker compose -f docker-compose.yml logs --tail=200 msgworker
```

## 7. 排障入口

- 服务起不来：看 `/readyz` 的 error 和容器日志。
- 消息不落库：看 msgworker `kafka_lag`、`messages_consumed`、`mongo_ops_total`、DLQ。
- 推送丢失：看 gateway drop counters、msgworker `push_dropped_total`、客户端 gap/pull。
- Agent 不回复：看 `agent_runs.status`、provider metrics、approval 状态、`agent_run_steps`。
- 搜索不可用：看 `SEARCH_UNAVAILABLE`、`search_index_*`、Meilisearch 健康。
- 认证失败：看 OpenFGA `/healthz`、store/model id、`OPENFGA_AUTO_BOOTSTRAP`。

更多见 [troubleshooting.md](troubleshooting.md)。
