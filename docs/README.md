# Nonoka IM 文档

这里是 Nonoka IM 的文档总入口。项目文档按“读者要完成什么”组织，而不是按文件历史堆叠。

> 文档以 `main` 分支代码为准。代码、proto、数据库迁移和配置 schema 是事实来源；当文档与代码冲突时，先修文档，必要时在同一个 PR 修代码。

## 从哪里开始

| 你是 | 先读 | 然后 |
| --- | --- | --- |
| 第一次运行项目 | [getting-started.md](getting-started.md) | [architecture.md](architecture.md) |
| 参与开发 | [development.md](development.md) | [architecture.md](architecture.md)、[AGENTS.md](../AGENTS.md) |
| 负责部署/运维 | [operations/README.md](operations/README.md) | [operations/deployment-matrix.md](operations/deployment-matrix.md)、[operations/deployment.md](operations/deployment.md)、[operations/kubernetes.md](operations/kubernetes.md) |
| 对接 API / SDK | [reference/README.md](reference/README.md) | [reference/http-api.md](reference/http-api.md)、[reference/websocket.md](reference/websocket.md) |
| 理解内部设计 | [design/README.md](design/README.md) | [design/guarantees-and-limits.md](design/guarantees-and-limits.md)、[design/known-limitations.md](design/known-limitations.md)、[design/message-delivery.md](design/message-delivery.md)、[design/agent-runtime.md](design/agent-runtime.md) |
| 做性能测试 | [benchmarks/README.md](benchmarks/README.md) | [benchmarks/perf-gates.md](benchmarks/perf-gates.md) |
| 查历史方案 | [archive/README.md](archive/README.md) | 对应归档文档 |

## 文档状态

| 状态     | 含义                                               | 位置                                        |
| -------- | -------------------------------------------------- | ------------------------------------------- |
| Current  | 描述当前 `main` 的行为，随代码更新                 | `docs/` 根目录、`operations/`、`reference/` |
| Design   | 解释已实现子系统的设计、不变量和权衡               | `docs/design/`                              |
| Report   | 一次性 benchmark / 压测快照，数字不随后续代码改写  | `docs/benchmarks/reports/`                  |
| Archived | 历史计划、审查或已被取代的报告，可能不代表当前代码 | `docs/archive/`                             |

## 目录

### 入门

- [getting-started.md](getting-started.md) — 5 分钟启动完整栈、注册登录、发第一条消息、运行 SDK 示例。
- [development.md](development.md) — 本地基础设施、构建和运行各进程、前端开发、proto/wire 生成、测试与调试。

### 架构与设计

- [architecture.md](architecture.md) — 进程拓扑、bounded context、依赖方向、消息/Agent/Bot 主流程、存储职责。
- [design/guarantees-and-limits.md](design/guarantees-and-limits.md) — 数据归属/一致性矩阵、at-least-once 投递、故障模型、容量边界和非目标。
- [design/known-limitations.md](design/known-limitations.md) — Kafka consumer/commit tracker、gateway readiness、bot/PeerBus/coalescer 等已知限制、检测信号和人工恢复边界。
- [design/message-delivery.md](design/message-delivery.md) — topic/seq/msg_id、幂等、回执、撤回、pull/gap、群 fan-out。
- [design/hot-group-fanout.md](design/hot-group-fanout.md) — 群消息批量持久化、`CMD_NOTIFY_BATCH` / `CMD_ACK_BATCH`、有序 lane。
- [design/agent-runtime.md](design/agent-runtime.md) — model catalog、run 生命周期、claim、审批、工具/MCP/Skill、stream/replay。
- [design/agent-scheduling.md](design/agent-scheduling.md) — run class、公平队列、per-agent 并发与饥饿保护。
- [design/search.md](design/search.md) — MongoDB fallback、Meilisearch、自定义 SearchIndex 适配器。

### 部署与运维

- [operations/README.md](operations/README.md) — 运维文档索引。
- [operations/deployment-matrix.md](operations/deployment-matrix.md) — IM-only / IM+Bot / Full × single/HA profile、依赖/Secret、`agent-events` 要求和 IM-only API 范围。
- [operations/deployment.md](operations/deployment.md) — demo/scale/perf/cluster 拓扑、端口、迁移、secrets、生产检查。
- [operations/kubernetes.md](operations/kubernetes.md) — Helm chart profiles、多节点 kind HA lab、PDB/drain/rollout/HPA/Ingress/NetworkPolicy、gateway/msgworker/agent drill 和 runbook。
- [operations/observability.md](operations/observability.md) — health/ready、metrics、OTLP/Jaeger、告警、msgworker stall 恢复 runbook、pprof、日志。
- [operations/capacity.md](operations/capacity.md) — Kafka、MongoDB、PostgreSQL、Redis 的容量与扩缩容旋钮。
- [operations/pgbouncer-sizing.md](operations/pgbouncer-sizing.md) — PostgreSQL 连接预算与 PgBouncer 公式。
- [operations/retention.md](operations/retention.md) — IM、Agent、Audit 保留期、归档、备份。
- [operations/release.md](operations/release.md) — 发布前检查清单。
- [operations/troubleshooting.md](operations/troubleshooting.md) — 常见启动、连接、Kafka、MongoDB、Agent、Search 问题。

### 参考

- [reference/README.md](reference/README.md) — 参考文档索引。
- [reference/configuration.md](reference/configuration.md) — 配置优先级、`configs/` 文件矩阵、关键字段与环境变量。
- [reference/http-api.md](reference/http-api.md) — HTTP 错误信封、分页、幂等、DTO、路由清单。
- [reference/websocket.md](reference/websocket.md) — WebSocket `Packet`、命令、批量通知/ACK、Agent/Bot 流。
- [reference/bot-protocol.md](reference/bot-protocol.md) — External Bot Protocol v1。
- [reference/metrics.md](reference/metrics.md) — 关键 Prometheus 指标与建议告警。

### 性能与基准

- [benchmarks/README.md](benchmarks/README.md) — benchmark 方法论、harness 索引、报告索引、如何新增报告。
- [benchmarks/k8s-benchmark.md](benchmarks/k8s-benchmark.md) — Kubernetes 部署回归压测（P2P/group/reconnect/agent；kind 单宿主不是生产容量）。
- [benchmarks/im-loadtest.md](benchmarks/im-loadtest.md) — IM WebSocket 压测快速入口。
- [benchmarks/agent-loadtest.md](benchmarks/agent-loadtest.md) — Agent 端到端压测与 replica matrix。
- [benchmarks/perf-gates.md](benchmarks/perf-gates.md) — 群 fan-out / ACK gate、Kafka drill、Mongo write benchmark 的 runbook。
- [benchmarks/reports/](benchmarks/reports/) — 按时间归档的 curated 结果摘要；原始 run 为本地证据，不随仓库提交。

### 归档

- [archive/README.md](archive/README.md) — 归档说明与索引。

## 代码附近的文档

这些文档与代码或部署文件放在一起，`docs/` 只负责索引：

- [AGENTS.md](../AGENTS.md) — AI 编码助手和贡献者必读的项目规则。
- [CHANGELOG.md](../CHANGELOG.md) — 版本变更记录。
- [deploy/compose/README.md](../deploy/compose/README.md) — Compose 文件地图和拓扑选择。
- [deploy/compose/KAFKA_HA.md](../deploy/compose/KAFKA_HA.md) — 3-broker Kafka HA lab。
- [docs/operations/kubernetes.md](operations/kubernetes.md) — Kubernetes/Helm 与 kind app-HA lab。
- [deploy/compose/postgres-ha.md](../deploy/compose/postgres-ha.md) — PostgreSQL HA / PgBouncer lab。
- [deploy/compose/CLUSTER_BENCH.md](../deploy/compose/CLUSTER_BENCH.md) — Redis Cluster 压测栈。
- [test/loadtest/README.md](../test/loadtest/README.md) — `bin/loadtest` 的完整使用说明。
- [pkg/sdk/README.md](../pkg/sdk/README.md) — Go SDK 使用说明。
- [pkg/sdk/DESIGN.md](../pkg/sdk/DESIGN.md) — Go SDK 设计。
- [pkg/botsdk/README.md](../pkg/botsdk/README.md) — External Bot Go SDK。
- [web/app/README.md](../web/app/README.md) — Web 客户端开发说明。
- [examples/chatapp/README.md](../examples/chatapp/README.md) — SDK 示例应用。
- [openapi.yaml](../openapi.yaml) — 由 proto 生成的 HTTP OpenAPI 定义。

## 写作约定

- 当前文档以中文为主；代码、命令、API 字段、指标名、协议字段保留英文。协议规范、benchmark 原始报告、archive 和 package docs 保留原文语言，避免翻译改变技术含义。
- Markdown 段落一段一行，不要按固定列宽手动换行；列表项和表格行同理。提交前运行 `make docs-format`。
- 当前文档不写日期。日期只出现在 `benchmarks/reports/`、`archive/` 和 `CHANGELOG.md`。
- 内部链接使用相对路径；不要链接到某个人的 fork 或临时分支。
- 一个事实只在一处维护：配置字段链接到 `internal/conf/conf.proto`，HTTP 路由链接到 `openapi.yaml` 或 proto，压测命令链接到 harness README。
- 行为、配置、部署或公共 API 变化时，同一个 PR 更新对应文档。归档文档不更新，只在需要时新增归档说明。
- 历史文档必须放在 `docs/archive/`，并在文件顶部标注“历史文档”，避免被当作当前事实。

## 旧路径映射

重构前的文档路径如下。外部链接如果仍指向旧路径，请使用新路径。

| 旧路径 | 新路径 |
| --- | --- |
| `docs/architecture.md` | `docs/architecture.md` |
| `docs/api-contract.md` | `docs/reference/http-api.md` |
| `docs/bot-protocol.md` | `docs/reference/bot-protocol.md` |
| `docs/operations.md` | `docs/operations/README.md` 及其子页面 |
| `docs/search-backend.md` | `docs/design/search.md` |
| `docs/hot-group-fanout.md` | `docs/design/hot-group-fanout.md` |
| `docs/agent-scheduling.md` | `docs/design/agent-scheduling.md` |
| `docs/agent-retention.md` | `docs/operations/retention.md` |
| `docs/agent-loadtest.md` | `docs/benchmarks/agent-loadtest.md` |
| `docs/perf-gates-2026-12.md` | `docs/benchmarks/perf-gates.md`、`docs/benchmarks/reports/2026-12-perf-gates.md` |
| `docs/benchmarks.md` | `docs/benchmarks/README.md` |
| `docs/pgbouncer-sizing.md` | `docs/operations/pgbouncer-sizing.md` |
| `docs/release.md` | `docs/operations/release.md` |
| `docs/history/*` | `docs/archive/*` |
| `test/loadtest/PERFORMANCE_REPORT_2026-11.md` | `docs/benchmarks/reports/2026-11-im-baseline.md` |

## 维护命令

```bash
make docs-format   # 用 Prettier 格式化所有 tracked Markdown
make docs-check    # 检查格式和相对链接
```

CI 会运行同样的检查。新增或移动文档后，记得更新本页索引和旧路径映射。
