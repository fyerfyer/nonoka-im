# Nonoka IM

Nonoka IM 是一个用 Go 实现的即时通讯（IM）系统，采用**模块化单体 + 异步 job worker**形态：Gateway 维护 WebSocket 长连接并提供 HTTP/gRPC API，MsgWorker 负责消息持久化、排序与推送，`agent-worker` 执行 AI Agent run，`bot-worker` 投递外部 Bot Webhook；进程之间通过 Kafka 解耦。仓库同时提供官方 Web 客户端（Next.js）和 Go SDK。

## 核心特性

### IM 主链路

- 统一 Topic 模型：单聊 `p2p_<uid1>_<uid2>`、群聊 `grp_<groupId>`、系统通知 `sys_<uid>`。
- WebSocket 二进制 Protobuf 帧，支持认证、心跳、发送、拉取、ACK、已读回执、送达回执、撤回。
- Gateway 与 MsgWorker 通过 Kafka 解耦；MsgWorker 按 topic 保序消费，支持 keyed worker pool 和群消息批量持久化。
- `msg_id` 使用 Snowflake；`topic_seq` 由 MongoDB 的 per-topic durable allocator 原子分配，Kafka rebalance 后不会复用低区间。Redis 只作为测试/嵌入模式的 fallback。
- `client_msg_id` + MongoDB 唯一索引实现幂等去重；重复写入读修复为同一个 canonical `msg_id/topic_seq`。
- 群消息使用 `CMD_NOTIFY_BATCH` / `CMD_ACK_BATCH`：一个 batch 对每个用户只发一个 frame，客户端只回一个 ACK；1000 人群默认按 recipient hash 拆成 4 条有序 lane。
- 单聊/系统推送失败进入 Redis 延迟重试队列；群聊推送是 best-effort，丢失的帧由客户端按 `topic_seq` gap/pull 恢复。
- 消息搜索按 topic 授权隔离。默认 MongoDB `content_text` fallback，可切换 Meilisearch 或自定义 `SearchIndex` 后端。
- 附件链路支持 JWT 上传/下载、短 TTL 签名媒体 URL、多附件和视觉模型 image part。

### Agent 平台

- 直连 OpenAI-compatible provider（DeepSeek/OpenAI/OpenRouter/vLLM 等）；扁平 `model_catalog` 保存 provider、`base_url`、上游 `model_key`、`key_ref`、价格和上下文。
- user/agent 每日与每月 runs/cost/token 配额、per-agent 并发、max tool turns，以及可选的 per-agent Redis RPM/TPM。
- `agent-events` 按 topic 分区保证同一会话的触发在 dispatch 前保序；consumer 把触发事件落成 queued run，interactive / batch 两个 worker pool 通过 `ClaimRunsWithQuota` 批量 claim。
- per-agent 公平队列（`agent_queue_heads`）避免 hot agent 占满候选窗口；sweeper 单 leader 回收 stale running run。
- 内置 9 个工具：`search_messages`、`get_conversation_context`、`send_message`、`read_file`、`get_topic_info`、`get_my_info`、`list_my_groups`、`get_group_members`，以及隐藏系统工具 `get_current_time`。
- 写类 MCP 工具会中断为卡片审批（`MSG_TYPE_AGENT_CARD`），审批后从 PostgreSQL checkpoint 恢复。
- run 事件通过 Gateway stream lane 推送，Redis 保存每个 run 最近 500 条事件（15m TTL）供重连回放；非 delta 事件落 `agent_run_steps`。
- 回答通过 `agent_run_citations` 记录检索来源，聊天 UI 渲染 source chips；Run detail 展示 trace、cost 和 sources。
- 敏感动作写入 append-only `audit_events`（before/after 白名单脱敏，不记录 prompt/正文/密钥）。

### External Bot

- Bot token + 签名 Webhook 接收 mention/DM 事件，支持幂等发送、重试、投递日志和 ephemeral 流式回复。
- 参考 SDK 在 `pkg/botsdk`，完整协议见 [docs/reference/bot-protocol.md](docs/reference/bot-protocol.md)。
- Web 端 `/developer` 提供 Bot、token、Webhook、投递日志和 quickstart 管理。

### 客户端与可观测性

- 官方 Web 客户端：Next.js 16 + React 19 + TypeScript + Tailwind CSS 4 + shadcn/ui，支持单聊、群聊、搜索、附件、Agent 流式回复、审批和管理台。
- Go SDK：HTTP + WebSocket、资源模块、typed errors、幂等发送、批量发送、断线重连、gap 恢复和 RunStream。
- Prometheus metrics、OTLP trace（demo 默认 Jaeger）、Kafka DLQ、msgworker lag/commit/handler stall、DB pool 和 Agent outbox/search backlog 告警规则，规则文件在 [deploy/observability/alerts.yml](deploy/observability/alerts.yml)。
- Kubernetes/Helm app-HA 部署路径：gateway/msgworker 多副本、迁移 Job、探针排空、PDB/HPA/Ingress 和 kind fault-drill lab。

## Scope / not production SLA

Nonoka IM 是一个可学习的轻量 IM + Agent 平台，不是开箱即用的生产 SLA 产品。消息路径提供 at-least-once 持久化、单 topic 有序、`client_msg_id` 幂等去重、在线推送 best-effort 和 durable pull/gap 恢复；它不提供端到端 exactly-once、跨存储事务或多 AZ 容灾。

Helm 的 IM-only / IM+Bot / Full profile 只决定启动哪些 worker，不裁剪 gateway API，也不安装 PostgreSQL、MongoDB、Redis、Kafka、OpenFGA。所有 profile 都需要这些依赖和 Agent/Bot sealing key；kind/Compose 的 HA 和压测结果是 lab 证据，不是生产容量承诺。

数据归属、投递语义、失败模型、容量边界和明确非目标见 [docs/design/guarantees-and-limits.md](docs/design/guarantees-and-limits.md)；当前实现仍然存在的限制、检测信号和人工恢复边界见 [docs/design/known-limitations.md](docs/design/known-limitations.md)；profile、依赖/Secret 和 IM-only API 范围见 [docs/operations/deployment-matrix.md](docs/operations/deployment-matrix.md)。

## 架构概览

```text
Browser / Go SDK / Bot
        │ HTTP + WebSocket
        ▼
┌──────────────────────────────┐
│ cmd/nonoka-im                │
│  - HTTP / gRPC API           │
│  - WebSocket Gateway         │
│  - gRPC PushService          │
└───────┬──────────────┬───────┘
        │              │
        │              └──────────────► Redis (sessions / routing / lease / replay)
        ▼
  Kafka im-messages
        │
        ▼
┌──────────────────────────────┐       ┌──────────────────────┐
│ cmd/msgworker                │       │ PostgreSQL           │
│  - keyed ordered dispatch    │◄─────►│ users / conversations│
│  - topic_seq / msg_id        │       │ agent runs / audit   │
│  - MongoDB write + fan-out   │       └──────────────────────┘
└───────┬──────────────┬───────┘
        │              │
        ▼              ▼
   MongoDB        Gateway gRPC push
 (messages/inbox)

Agent / bot path:
IM mention/DM ──► Kafka agent-events ──► cmd/agent-worker (Eino + model_catalog)
                                      └─► cmd/bot-worker (signed webhook delivery)
Authorization: OpenFGA
```

`cmd/nonoka-im` 与 `cmd/msgworker` 是 IM 主链路；`agent-worker`、`bot-worker` 使用独立 Kafka consumer group，可独立扩缩容。所有长运行进程提供 `/metrics`，job worker 还提供 `/healthz`、`/readyz`。

## 技术栈

| 层级         | 技术                                               |
| ------------ | -------------------------------------------------- |
| 服务框架     | Go 1.25 + Kratos v2                                |
| 协议         | Protobuf / gRPC / HTTP / WebSocket                 |
| 消息队列     | Kafka                                              |
| 关系型数据   | PostgreSQL (GORM)                                  |
| 缓存/路由/流 | Redis                                              |
| 消息存储     | MongoDB                                            |
| 消息搜索     | MongoDB fallback / Meilisearch（可选）             |
| 授权         | OpenFGA                                            |
| Tracing      | OpenTelemetry / Jaeger                             |
| 依赖注入     | Wire                                               |
| 部署         | Docker / Docker Compose / Kubernetes（Helm）       |
| Web 客户端   | Next.js 16 + TypeScript + Tailwind CSS + shadcn/ui |

## 快速开始

```bash
make demo
```

该命令构建并启动 PostgreSQL、Redis、MongoDB、Kafka、OpenFGA、`nonoka-im`、`msgworker`、`agent-worker`、`bot-worker` 与 Web 前端。前端在 <http://localhost:3001>，后端 HTTP 在 <http://localhost:8000>。停止并清理：

```bash
make demo-down
```

首次构建需要能访问 Go 模块代理和 npm registry。如果宿主端口被占用，可以只改映射端口：

```bash
NONOKA_HTTP_PORT=8001 NONOKA_GRPC_PORT=9003 NONOKA_WEB_PORT=3010 NONOKA_POSTGRES_PORT=55432 \
  docker compose -f docker-compose.yml up -d --build
```

在仓库根目录的 `.env` 设置 `DEEPSEEK_API_KEY` 后，Agent 才能调用模型。没有 key 时 IM 仍可正常使用，Agent 只会在运行时报告模型不可用。平台管理员通过 `AGENT_ADMIN_USER_IDS=<user-id>` 指定，注册用户后重启 `nonoka-im` 即可写入 OpenFGA `platform:global#admin`。

更详细的本地开发、配置和故障排查见 [docs/getting-started.md](docs/getting-started.md) 与 [docs/development.md](docs/development.md)。

Kubernetes 部署使用 dependency-free Helm chart，组件 profile 可选：

```bash
# 多节点 HA lab：1 control-plane + 3 workers，Calico + metrics-server + Traefik
make k8s-up
make k8s-ha-drill      # PDB/drain/rollout/HPA/Ingress/NetworkPolicy/Agent drills
make k8s-bench         # K8s 部署回归压测（需要 lab 已启动）
make k8s-bench-sweep   # msgworker CPU/并发 sweep（默认 dry-run）
make k8s-down

# 单节点快速 lab
make k8s-kind-up
make k8s-fault-gateway
make k8s-kind-down
```

运维和 harness 自测命令：

```bash
make alert-rules-test   # 解析并断言 deploy/observability/alerts.yml，不需要 Prometheus
make msgworker-recover  # 检测 msgworker 消费/commit 停滞；默认 dry-run，ARGS="--execute" 才重启
make k8s-bench-test     # scripts/k8s-bench.sh 的 cluster-free 自测
```

`deploy/observability/alerts.yml` 覆盖 msgworker lag/commit/handler stall、DLQ、DB pool 和 outbox backlog。`make msgworker-recover`（底层 `scripts/msgworker-recover.sh`）只在告警确认后使用：默认 dry-run，带有采样、30 分钟冷却和 6 小时/3 次重启预算，不修改 Kafka offset。检测信号、仍存在的限制和非目标见 [docs/design/known-limitations.md](docs/design/known-limitations.md)。

Chart profile：`values-im.yaml`（IM-only，默认）、`values-im-bot.yaml`（IM+Bot）、`values-full.yaml`（完整 Agent 平台）、`values-ha.yaml`（完整 HA，Traefik 默认）、`values-im-ha.yaml` / `values-im-bot-ha.yaml`（standalone IM/IM+Bot HA）、`values-ha-nginx.yaml`（legacy ingress overlay）、`values-ha-lab.yaml`（多节点 lab）、`values-kind.yaml`（单节点 lab）。完整说明见 [docs/operations/deployment-matrix.md](docs/operations/deployment-matrix.md) 和 [docs/operations/kubernetes.md](docs/operations/kubernetes.md)。

## 项目结构

```text
.
├── api/im/v1                  # IM Protobuf API（auth / message / dispatch / push / packet ...）
├── api/agent/v1               # Agent 管理、运行、审批、模型、MCP、Skill API
├── api/bot/v1                 # External Bot 管理 API
├── cmd
│   ├── nonoka-im              # 主服务：HTTP/gRPC API + WebSocket Gateway
│   ├── msgworker              # Kafka 消费、序列号、MongoDB 落库与推送
│   ├── agent-worker           # Agent run 消费、执行、审批与 sweeper
│   ├── bot-worker             # 外部 Bot Webhook 事件消费与投递
│   ├── nonoka-migrate         # PostgreSQL schema 迁移
│   ├── authz-migrate          # OpenFGA 模型/历史数据回填
│   ├── search-index           # 从 MongoDB 重建可选 Meilisearch 索引
│   └── im-retention           # IM 历史消息/收件箱保留期清理
├── internal
│   ├── im/                    # IM domain/app/storage/consumer/push/seq/search
│   ├── agent/                 # Agent domain/port/app/eino/tools/mcp/skills/worker
│   ├── bot/                   # 外部 Bot domain/app/worker/delivery/stream
│   ├── llm/                   # model catalog 与 direct provider 解析
│   ├── audit/                 # append-only 审计
│   ├── gateway/               # WebSocket 连接、会话与上行 Kafka producer
│   ├── service/               # Kratos transport 适配（DTO ↔ domain/app）
│   ├── biz/                   # 共享 usecase 与消费侧接口
│   ├── data/                  # PostgreSQL / Redis / MongoDB 仓储实现
│   ├── messaging/             # IM 集成契约与适配器
│   ├── realtime/              # Gateway 推送 / run stream 契约
│   ├── kafka/                 # 共享 consumer/publisher、trace、DLQ
│   ├── authz/                 # OpenFGA 封装
│   └── server/ conf/ metrics/ topic/
├── pkg/sdk                    # Go SDK（人类 / Agent 客户端）
├── pkg/botsdk                 # Go External Bot SDK
├── examples/chatapp           # 完整聊天示例
├── web/app                    # 官方 Web 客户端（Next.js App Router）
├── deploy/compose             # Compose 拓扑（demo/scale/cluster/test）与部署参考
├── deploy/helm/nonoka-im      # Kubernetes Helm chart（应用进程；不含数据库/Kafka）
├── deploy/k8s                 # kind cluster（单节点/多节点）、Calico/metrics-server/Traefik addons、DEV/LAB ONLY 依赖
├── configs                    # 运行配置
├── docs                       # 当前设计/运维文档；历史文档在 docs/archive/
├── test/integration           # 真实基础设施集成测试
└── docker-compose*.yml        # include 包装：demo / scale / cluster / test
```

根目录的 `docker-compose*.yml` 只是薄 `include` 包装，实际拓扑位于 `deploy/compose/`。每个拓扑使用独立的 Compose project，避免容器和卷互相污染。

## 文档

完整文档地图见 [docs/README.md](docs/README.md)。

| 主题 | 文档 |
| --- | --- |
| 快速开始 / 本地开发 | [docs/getting-started.md](docs/getting-started.md)、[docs/development.md](docs/development.md) |
| 范围 / 保证 / 非目标 | [docs/design/guarantees-and-limits.md](docs/design/guarantees-and-limits.md) |
| 已知限制 / 恢复边界 | [docs/design/known-limitations.md](docs/design/known-limitations.md) |
| 架构与边界 | [docs/architecture.md](docs/architecture.md) |
| 部署 profile / 依赖 / Secret | [docs/operations/deployment-matrix.md](docs/operations/deployment-matrix.md) |
| 消息投递 / 群 fan-out | [docs/design/message-delivery.md](docs/design/message-delivery.md)、[docs/design/hot-group-fanout.md](docs/design/hot-group-fanout.md) |
| Agent 运行时 / 调度 | [docs/design/agent-runtime.md](docs/design/agent-runtime.md)、[docs/design/agent-scheduling.md](docs/design/agent-scheduling.md) |
| HTTP / WebSocket / Bot 协议 | [docs/reference/http-api.md](docs/reference/http-api.md)、[docs/reference/websocket.md](docs/reference/websocket.md)、[docs/reference/bot-protocol.md](docs/reference/bot-protocol.md) |
| 配置 | [docs/reference/configuration.md](docs/reference/configuration.md) |
| 部署 / 观测 / 容量 / 保留期 | [docs/operations/](docs/operations/) |
| Kubernetes / HA lab / K8s bench | [docs/operations/kubernetes.md](docs/operations/kubernetes.md)、[docs/benchmarks/k8s-benchmark.md](docs/benchmarks/k8s-benchmark.md) |
| 压测与报告 | [docs/benchmarks/README.md](docs/benchmarks/README.md) |
| 历史方案 | [docs/archive/README.md](docs/archive/README.md) |

## 测试

项目使用真实 PostgreSQL、Redis、MongoDB、Kafka、OpenFGA 做集成测试。

```bash
make test              # 起依赖 → architecture/unit/race → 完整 integration → 清理
make test-arch         # 只跑包边界架构测试
make test-deps-up      # 只起测试依赖
make test-deps-down    # 清理测试依赖
```

分组测试见 [docs/development.md](docs/development.md)。CI 还会跑 `go vet`、Wire drift、Docker build、前端 lint/tsc/build 和 release gate。

## 贡献

欢迎提交 issue 和 PR。提交前至少跑 `make test` 和 `make docs-check`；开发约定和目录边界见 [AGENTS.md](AGENTS.md) 与 [docs/development.md](docs/development.md)。

## 许可证

[MIT](LICENSE)
