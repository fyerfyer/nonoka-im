# 可观测性

本文覆盖健康检查、metrics、tracing、告警、pprof 和日志。指标清单见 [../reference/metrics.md](../reference/metrics.md)。

## 1. 健康检查

| 进程                | Liveness   | Readiness | 说明                                                                 |
| ------------------- | ---------- | --------- | -------------------------------------------------------------------- |
| `nonoka-im` gateway | `/healthz` | `/readyz` | readiness 检查 Redis routing 依赖；Compose healthcheck 用 `/healthz` |
| `msgworker`         | `/healthz` | `/readyz` | readiness 检查 Kafka consumer 首次读取、PostgreSQL、MongoDB          |
| `agent-worker`      | `/healthz` | `/readyz` | readiness 检查 Kafka、PostgreSQL、MongoDB                            |
| `bot-worker`        | `/healthz` | `/readyz` | readiness 检查 Kafka、PostgreSQL、MongoDB                            |
| OpenFGA             | `/healthz` | —         | distroless 镜像，Compose 用一次性 barrier 轮询                       |

```bash
curl -fsS http://127.0.0.1:8000/healthz
curl -fsS http://127.0.0.1:8000/readyz
docker compose -f docker-compose.yml exec msgworker wget -qO- http://127.0.0.1:18001/readyz
```

`/healthz` 和 `/readyz` 故意做得很便宜，不需要 metrics token。不要把 readiness 做成深度 DB 查询；当前实现只做 ping/consumer ready 检查。

## 2. Metrics

- Gateway：`http://<gateway>:8000/metrics`。
- MsgWorker：`METRICS_ADDR` 或 `observability.metrics_addr`，默认 `0.0.0.0:18001`；scale/perf 用 `9001`。
- AgentWorker：`:8091`；BotWorker：`:8093`。

`OBSERVABILITY_METRICS_TOKEN` 非空时，Prometheus 必须带 `Authorization: Bearer <token>` 或 `X-Observability-Token`。token 保护只作用于 `/metrics`，不影响 health。

关键面板建议：

- Gateway：active connections、publish/push latency、drop counters、admission rejected。
- MsgWorker：Kafka lag、consumed/processed、DLQ、push attempts/failures/drops、conversation pending、push lane。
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

仓库自带 Prometheus 规则：[deploy/observability/alerts.yml](../../deploy/observability/alerts.yml)。当前覆盖 Agent outbox 和 search-index backlog：

- `NonokaAgentOutboxFailed`
- `NonokaAgentOutboxBacklogOld`
- `NonokaSearchIndexFailed`
- `NonokaSearchIndexBacklogOld`

DLQ 深度、queue age、consumer lag、provider 失败和 PostgreSQL/Redis pool 健康已经导出为 metrics，但没有内置告警；请接入自己的告警栈。建议至少覆盖：

- `up{job=...} == 0`、`/readyz` 失败。
- Kafka lag 持续 > 0；consumer group 不在 Stable。
- `nonoka_gateway_*_dropped_total` 增长。
- `nonoka_msgworker_push_failed_total` / `push_dropped_total` 增长。
- `nonoka_agent_queue_oldest_age_seconds_by_class` 超过 SLO。
- `nonoka_agent_provider_circuit_open` / `mcp_circuit_open` 为 1。
- `nonoka_db_pool_wait_count_total` 增长或 `in_use_connections` 接近 max。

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
