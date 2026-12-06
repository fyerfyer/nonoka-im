# AGENTS.md — nonoka-im 开发指南

面向 AI 编码助手的项目说明书。开始任何任务前先读完本文件，再按需读 `docs/` 下的专题文档。

## 项目概述

nonoka-im 是一个 Go 实现的即时通讯（IM）系统，使用 Kratos v2 作为工具箱，形态是**模块化单体 + 异步 job worker**。核心架构：**Gateway（WebSocket 长连接 + gRPC/HTTP API）与 MsgWorker（消息持久化 / 排序 / 推送）通过 Kafka 解耦**；`agent-worker` 执行 AI Agent run，`bot-worker` 投递外部 bot Webhook。前端是 Next.js Web 应用。

## 服务入口（cmd/）

- `cmd/nonoka-im` — 网关主服务：gRPC + HTTP server、WebSocket server、Redis 心跳节点注册，wire 依赖注入。
- `cmd/msgworker` — Kafka 消费者：消费 `im-messages` → keyed dispatcher 按 topic 保序并发；群消息按 `msgworker.group_batch_size` 批量 drain 成一次 `SaveGroupBatch` InsertMany（部分失败回退单条重试/DLQ）→ 生成 `topic_seq` / `msg_id` → MongoDB 落库 → 会话摘要按 batch 入队 → 按 `group_fanout_lanes` 的 recipient hash 有序 lane 并发推送。Gateway 每个 batch 只给每个用户发一个 `CMD_NOTIFY_BATCH` frame，客户端回一个 `CMD_ACK_BATCH`。暴露 broker committed lag、fetch/processed/commit age、inflight、`commit_pending` 和失败计数；消费停滞用 `NonokaMsgworker*Stalled` 告警检测，`scripts/msgworker-recover.sh`（默认 dry-run）做有界人工恢复。
- `cmd/agent-worker` — AI agent worker：消费 Kafka `agent-events`，用 CloudWeGo Eino 直连 OpenAI-compatible provider 执行 agent，经 OpenFGA 鉴权后通过内部 HTTP 把回复发回 IM。consumer 只把触发事件批量落成 queued run（`agent_runs`），interactive / batch 两个 worker pool 通过 `ClaimRunsWithQuota` 批量 claim；`agent_runs.run_class` 决定 pool；`agent-events` 以 topic 为 Kafka key，保证同一会话的触发在 dispatch 前保序；replay 使用 `agent_queue_heads` 做 per-agent 公平轮转。
- `cmd/bot-worker` — 外部 bot 投递 worker：消费 Kafka `agent-events`，为 mention/DM 解析外部 bot、落 `bot_deliveries`、签名 POST Webhook、重试/清理。
- `cmd/nonoka-migrate` / `cmd/authz-migrate` / `cmd/search-index` / `cmd/im-retention` — 一次性迁移、回填、索引重建与保留期清理工具。

## 核心包（internal/）

- `gateway/` — WebSocket 连接/会话管理、上行消息 Kafka producer、节点注册表。每条连接分 control/stream/data 三条有界发送队列，写入优先级 control > stream > data。
- `service/` — Kratos transport 层：auth、message、group、user、conversation、dispatch、push、file，以及按资源拆分的 agent/run/approval/mcp/skill handler。**只做 DTO ↔ domain/app 转换，不直接依赖 `data` 或存储实现。**
- `biz/` — 认证等共享 usecase 与消费侧 repository 接口；IM 业务用例在 `internal/im/app`。
- `data/` — 数据访问：PostgreSQL repos（gorm）、Redis、MongoDB 装配；按 `im` / `agent` / `platform` / `bot` 子域组织。repository 接口由消费侧定义，data 只做实现和 domain↔row 映射。
- `im/` — IM bounded context：`domain`、`app`（Message/Query/Push/Outbox/Conversation/Group/File usecase + ports）、`storage/mongo`、`search`、`consumer`、`push`、`seq`、`group`。
- `agent/` — Agent 平台：`domain`、`port`、`app`、`app/admin`、`eino`、`tools/{catalog,builtin}`、`mcp`、`skills`、`skillspec`、`store`、`worker/executor/sweeper`、`event`、`credential`、`metrics`。
- `bot/` — 外部 bot 子域：`domain`、`app`、`worker`、`delivery`、`stream`、`ratelimit`。
- `llm/` — 扁平 `model_catalog` 的 CRUD/策展、bootstrap seed、provider `key_ref` 解析、可选 `/v1/models` probe，以及运行时 direct endpoint 解析。
- `audit/` — append-only 审计 usecase：actor/action/resource/before-after（白名单脱敏）/request-id/trace-id/ip；PostgreSQL adapter 在 `data/platform`。
- `realtime/` — 共享 Gateway 路由 / Pusher / RunStream 契约。
- `gatewayregistry/` — Gateway 发现、session key、alive-node 查询的共享实现。
- `messaging/` — IM 集成契约：根包只放 DTO/接口；`messaging/im`、`messaging/mongo`、`messaging/httpclient`、`messaging/kafka` 放适配器。
- `kafka/` — 共享 Kafka consumer/publisher、trace、DLQ 约定。
- `authz/` — OpenFGA 封装（`model.json` 为授权模型）。
- `server/` — Kratos server 装配、限流中间件；`conf/` — proto 定义的配置 schema；`metrics/` — Prometheus；`topic/` — topic 命名。

## 架构规范（必须遵守）

### 项目形态

nonoka-im 是**模块化单体 + 异步 job worker**，不追求网络微服务化。Kratos 是工具箱，不是拓扑要求；不要把“像 Kratos”理解为“每个进程都要有 HTTP/gRPC service/server 和 registry”。

| 应用 | Kratos 类型 | 说明 |
| --- | --- | --- |
| `cmd/nonoka-im` | `interface` / `service` | HTTP + gRPC + WebSocket；使用 `kratos.New`、wire、`internal/conf`、`internal/server`、`internal/service` |
| `cmd/msgworker` | `job` | Kafka `im-messages` consumer；transport 是 Kafka，不是 HTTP/gRPC |
| `cmd/agent-worker` | `job` | Kafka `agent-events` consumer + run worker + sweeper |
| `cmd/bot-worker` | `job` | Kafka `agent-events` consumer + Webhook delivery worker |
| `cmd/nonoka-migrate` / `cmd/authz-migrate` / `cmd/search-index` / `cmd/im-retention` | `task` | 一次性迁移、回填、索引重建与保留期清理工具 |

### 分层与依赖方向

```text
client -> DTO -> service -> DO -> biz/app -> DO -> data -> PO -> storage
```

- `internal/service`：只做 transport 适配与 DTO ↔ domain/app 转换；**不得 import `internal/data/*`、`internal/im/storage`**。
- `internal/biz` / `internal/agent/app` / `internal/im/app`：usecase、领域对象、repository 接口、业务错误；不依赖 transport 或 storage 实现。
- `internal/agent/domain`：纯实体/值对象；**不得 import gorm、mongo、eino、net/http**。
- `internal/agent/port`：应用拥有的端口（Runtime 接口 + Run/Resume DTO + 错误分类）；不得 import `eino`/`data`。
- `internal/data/*`：repository 实现、row model、mapper、存储错误翻译；不得 import `service`/`api`。
- `consumer` / `gateway` / `eino` / `mcp` / `skills`：适配器；调用 app/biz，不写业务分支。
- `cmd/*`：composition root；只做配置、DI、lifecycle，不写业务逻辑。

硬性规则：

- `agent/app` 不 import `agent/eino`、`data/*`、`im/storage`。
- `service` 不 import `data/*`、`im/storage`；需要数据时通过 biz/app 接口。
- `data/im`、`data/agent`、`data/platform` 之间不要互相 import 具体 Store；跨子域通过 domain/port。
- 新增 job 代码：`internal/<domain>/app` + `internal/<domain>/consumer`；不要再把逻辑堆进 `cmd/*/main.go`。

### 新功能落点

- **新 HTTP API**：`api/...proto` → `make api` → `internal/service` DTO 转换 → `internal/biz`/`app` usecase → `internal/data` repository。
- **新 Agent 工具**：`internal/agent/tools/catalog` 加 `Definition`（category/risk/default policy/side effect/summarize）→ `internal/agent/tools/builtin` 加 handler（或 `mcp`）→ 测试。不要在 `eino` 里写 `switch toolName`。新工具必须用 `utils.InferTool` + typed request structs；先查 Eino ADK/middleware，不要手写第二个 agent loop；敏感动作写入 `audit_events`。
- **新 Agent 能力/策略**：优先放 `agent/domain`（纯规则）或 `agent/app`（编排）；`eino` 只做适配。
- **新 Kafka job**：`cmd/<job>` 只装配；消费/执行/重试/清理拆到 `internal/<domain>/{consumer,app,worker}`。
- **新存储**：row model + mapper 放 `internal/data/<domain>`；domain 保持无 tag；错误在 adapter 内翻译成 domain error。

### Job 应用的 Kratos 接入方式

Kafka job 不需要伪造 HTTP/gRPC service，但应统一 lifecycle/config/log/metrics：

```go
type WorkerServer struct{ /* consumer, app service, cleanup */ }

func (s *WorkerServer) Start(ctx context.Context) error { return s.consumer.Start(ctx) }
func (s *WorkerServer) Stop(ctx context.Context) error  { return s.consumer.Stop() }

app := kratos.New(
    kratos.Name("msgworker"),
    kratos.Server(workerServer), // transport.Server 接口
)
```

- 不要给 Kafka job 注册 registry；consumer group 本身就是发现/负载均衡。
- `msgworker` / `agent-worker` 复用 `internal/conf`、`internal/metrics`、Kratos log/lifecycle；环境变量只做覆盖与 secret 注入。
- HTTP/gRPC 的 auth/rate-limit/recovery/tracing 用 Kratos middleware；WebSocket 握手单独认证。

### 架构测试

修改边界相关代码时，优先补/更新 architecture tests（`go list -deps` 或 `golang.org/x/tools/go/packages`），至少覆盖：

- `agent/domain` 不依赖 gorm/mongo/eino；
- `agent/app` 不依赖 `eino`/`data`/`im/storage`；
- `service` 不依赖 `data`/`im/storage`；
- `data` 不依赖 `service`/`api`。

## 工具链与常用命令

Go 1.25，Kratos v2.9.2，wire（DI），gorm + PostgreSQL，go-redis v9，mongo-driver v2，segmentio/kafka-go，gorilla/websocket，OpenFGA。前端 pnpm 10 + Node 20。

- `make init` — 安装 protoc 插件 / kratos / wire。
- `make api` / `make config` — 改 proto 后重新生成（`api/**` / `internal/**`）；前端 proto 用 `pnpm proto:gen`（在 `web/app/`）。
- `make generate` — `go generate ./...`（含 wire）+ `go mod tidy`。**改了 wire 注入后必须跑。**
- `make build` — 构建生产二进制到 `bin/`。
- `make tools` — 构建开发/压测工具到 `bin/`。
- `make docs-format` / `make docs-check` — 格式化/检查 Markdown。
- `make alert-rules-test` — 用 Python3 + PyYAML 解析并断言 `deploy/observability/alerts.yml`，不需要 Prometheus。
- `make msgworker-recover` — 检测 msgworker 消费/commit 停滞并做有界恢复；默认 dry-run，`ARGS="--execute"` 才重启 Deployment。
- `make k8s-lint` / `make k8s-chart-test` — 所有 profile 的 helm lint/template + 185 项 chart 断言；需要 Helm v3。
- `make k8s-up` / `make k8s-down` — 1 control-plane + 3 workers 的 kind HA lab（Calico + metrics-server + Traefik）；`make k8s-kind-up` 是单节点快速 lab 的别名。
- `make k8s-fault-gateway` / `k8s-fault-msgworker` / `k8s-fault-agent` — SDK/Agent 负载下的 Pod kill、sweeper、持久化和重复回复 gate。
- `make k8s-drill-pdb` / `drain` / `rollout` / `hpa` / `ingress` / `netpol` / `topology` / `k8s-ha-drill` — 多节点 HA 行为演练。
- `make k8s-bench` — K8s 部署回归压测（P2P/group/reconnect/agent；kind 单宿主不是生产容量）；默认抓 cAdvisor `resources.json`/`resource_pressure`，`PROFILE=1` 抓 token-protected pprof。
- `make k8s-bench-test` — `scripts/k8s-bench.sh` 的 cluster-free 自测。
- `make k8s-bench-sweep` — msgworker CPU/并发 sweep；默认 dry-run，`ARGS="DRY_RUN=0"` 才改 Helm release 并在结束时 rollback。
- `./scripts/k8s-plan.sh` — 节点数、副本、PDB/HPA、topology spread 的拓扑规划校验。
- 无 lint target；CI 跑 gofmt、`go mod tidy -diff`、`make compose-config`、`make k8s-lint`、wire 校验、架构/集成/race/release-gate 测试，并单独跑 `go vet ./...`。前端：`pnpm lint` / `pnpm format`，CI 还会校验 `pnpm proto:gen` 生成物无 diff。

### 分支命名

- 分支名不要带阶段标签（`p0` / `p1` / `phase1` 等），阶段属于规划文档，不属于 git 历史。
- 使用 `feat/<topic>`、`fix/<topic>`、`refactor/<topic>`、`test/<topic>` 或 `chore/<topic>`，例如 `feat/trust-security`。

## 配置文件（configs/）

- `config.yaml` — 本地开发默认（HTTP 8000 / gRPC 9002，直连本机基础设施）。
- `config.local-infra.yaml` — 本机二进制直连 demo 基础设施容器。
- `config.docker.yaml` — demo 容器内挂载。
- `config.scale.yaml` + `nginx-scale.conf` — scale demo。
- `config.perf.yaml` — lean perf stack。
- `config.cluster.yaml` — Redis Cluster benchmark。
- `config.test.yaml` / `config.test.gateway1/2.yaml` — 双网关/手动联调。
- `agent-worker.yaml` / `bot-worker.yaml` — 独立 worker 配置。

## Kubernetes / HA lab

Kubernetes 部署使用 `deploy/helm/nonoka-im`：chart 管理 gateway、msgworker、agent-worker、bot-worker 和 `nonoka-migrate` hook Job；**不管理 PostgreSQL / Redis / MongoDB / Kafka / OpenFGA**。`existingSecret` 的 key 是应用环境变量名，生产固定 OpenFGA store/model 并关闭 auto bootstrap。

- chart 值文件：`values.yaml` / `values-im.yaml`（IM-only）、`values-im-bot.yaml`（IM+Bot）、`values-full.yaml`（Full）、`values-ha.yaml`（完整 HA，默认 Traefik）、`values-im-ha.yaml` / `values-im-bot-ha.yaml`（standalone IM/IM+Bot HA）、`values-ha-nginx.yaml`（legacy ingress overlay）、`values-ha-lab.yaml`（多节点 lab）、`values-kind.yaml`（单节点 lab）。
- profile 只控制 workload，不裁剪 gateway API；IM-only 仍需 PostgreSQL/MongoDB/Kafka/Redis/OpenFGA 和 `AGENT_SECRET_KEY`，并需要预建 `agent-events`/DLQ。详见 `docs/operations/deployment-matrix.md`。
- kind 依赖：`deploy/k8s/lab/deps.yaml` 是 DEV/LAB ONLY 单节点 emptyDir 栈；`deploy/k8s/kind/cluster.yaml` 把 NodePort 30080 映射到宿主 18000（单节点），`cluster-ha.yaml` 是 1 CP + 3 workers + Calico 的多节点 lab。HA profile 默认 Traefik；只有存量 ingress-nginx 环境才叠加 `values-ha-nginx.yaml`。
- addons：`deploy/k8s/lab/addons/` 提供 vendored Calico、metrics-server 和 Traefik chart/values；HA lab 用 Calico 真实执行 NetworkPolicy。
- 操作手册：`docs/operations/kubernetes.md`，包含探针/排空、PDB/HPA/Ingress、NetworkPolicy、kind quickstart、fault drill 和 runbook。
- 数据归属、投递保证、故障模型、容量边界和非目标：`docs/design/guarantees-and-limits.md`。不要把 kind/Compose 结果写成生产 HA、SLA 或容量。
- 本地验证：`make k8s-up` → `make k8s-ha-drill` / `make k8s-bench` → `make k8s-down`；单节点快速验证用 `make k8s-kind-up`。调 msgworker CPU/并发时用 `make k8s-bench-sweep`（默认 dry-run）。k8s-bench 默认抓 cAdvisor resource evidence，`PROFILE=1` 抓 lab-only、token-protected pprof；`resource_evidence` skip 不等于 pass。不要用这些 lab 结果声称生产 HA：kind 是单 Docker host，依赖仍是单节点 emptyDir，没有 multi-AZ、TLS/SASL 或持久化证明。
- 测试：`test/k8se2e` 是 opt-in Go e2e（`NONOKA_K8S_E2E=1`），驱动真实 lab drill；`scripts/k8s-chart-test.sh` 和 `scripts/k8s-plan-test.sh` 不需要集群。

## 测试规范（重要）

### 必须使用真实基础设施做集成测试

**所有功能改动必须通过 `docker-compose.test.yml` 启动的真实基础设施（PostgreSQL、Redis、MongoDB、Kafka、OpenFGA）做集成测试，不允许只用 mock / 单元测试充数。**

```bash
make test            # 一键：起依赖 → 架构/单元/race → 一次性跑 test/integration + test/loadtest → 清理
make test-deps-up    # 只起依赖
make test-auth / test-gateway / test-gateway-concurrent / test-kafka   # 分组测试
make test-release-gate # 发布前 claim/sweeper/outbox/shutdown/search 门禁
make test-deps-down  # 清理
```

集成测试代码在 `test/integration/`。新增功能应在该目录补充对应的集成测试。`docker-compose.test.yml` 使用独立端口（PostgreSQL 5433、Redis 6381、MongoDB 27018、Kafka 9093、Meilisearch 7701、OpenFGA 8081），与 demo 的 5432/6380/27017/9092/7700/8080 分离；完整 integration 预算由 `INTEGRATION_TIMEOUT=45m` 控制。

### AI / agent 相关测试

默认的 `make test` / CI 不调用真实模型；它们用 fake runtime 覆盖 Agent 编排。真实 LLM 测试是 opt-in：`test/agentlive/` 需要 `NONOKA_AGENT_LIVE=1`，并从项目根目录 `.env` 读取 `DEEPSEEK_API_KEY`。真实公网 MCP 测试用 `NONOKA_MCP_LIVE=1` 开启。**不要把 key 写进代码或提交 `.env`。**

## 新功能开发流程（必须遵守）

1. **先理解现状再动手**：读现有代码与目录结构，优先用 CodeGraph 探索；涉及不熟悉的库/组件/方案时，可 web search 官方文档和同类开源实现。
2. **先审视、后实现**：动手前审视当前实现，若发现严重问题（架构缺陷、明显 bug、安全隐患等），先向用户提出并讨论，达成一致后再重构/优化。
3. **补测试**：在现有测试架构（`test/integration/` 等）基础上补充，不要只写 mock 单测。

## 完成前后端功能后的验收流程（必须执行）

1. `make demo` 启动完整栈（前端 <http://localhost:3001>，后端 HTTP 8000）。
2. 确认各容器正常启动。
3. 用 **Playwright** 在浏览器里实测：注册 / 登录等基本流程 + 本次新实现的功能，确认真实可用。
4. 有问题先看日志排查：`docker compose -f docker-compose.yml logs <service>`。
5. 验收完成后 `make demo-down` 清理。

多网关场景用 `make demo-scale`；纯性能门禁用 `make demo-perf`。所有运行配置统一放在 `configs/`。

## 文档规范

- 当前文档在 `docs/`，历史文档在 `docs/archive/`；`docs/README.md` 是总入口。
- 范围、数据归属、投递保证、容量边界和非目标以 `docs/design/guarantees-and-limits.md` 为准；仍存在的实现限制、检测信号和人工恢复边界以 `docs/design/known-limitations.md` 为准；部署 profile/依赖/Secret 以 `docs/operations/deployment-matrix.md` 为准。
- 当前文档以中文为主；代码、命令、API 字段、指标名保留英文。
- Markdown 一段一行，不要按固定列宽手动换行；提交前运行 `make docs-format`。
- 行为、配置、部署或公共 API 变化时，同一个 PR 更新对应文档。
- benchmark 原始 run 只保存在本地 `test/loadtest/reports/`，`.gitignore` 忽略且不提交；长期结果整理成 `docs/benchmarks/reports/` 下的 curated report。不要在报告里放指向仓库内原始文件的 Markdown 链接。
- 不要新增“当前文档 + 历史文档混在一起”的 dated 文件；日期只放在 `docs/benchmarks/reports/`、`docs/archive/` 和 `CHANGELOG.md`。
- 旧文档不要直接删除；移到 `docs/archive/` 并加“历史文档”banner，更新 `docs/README.md` 的旧路径映射。

## 代码约定

- 提交前：`go vet ./...` 通过、gofmt 干净、相关集成测试通过。
- 改 `api/im/v1/*.proto` 后：`make api`；前端用到的话再跑 `web/app` 的 `pnpm proto:gen`。
- 改依赖注入后：`make generate` 重新生成 wire 代码。
- 目录边界：service 只做协议适配，业务进 `biz`/`app`，IM 存储在 `internal/im/storage/mongo`，平台存储进 `data`。完整规则见 `docs/architecture.md`。
- 文档以当前代码为准；`docs/archive/` 是历史记录，与代码冲突时以代码为准。

<!-- CODEGRAPH_START -->

## CodeGraph

In repositories indexed by CodeGraph (a `.codegraph/` directory exists at the repo root), reach for it BEFORE grep/find or reading files when you need to understand or locate code:

- **MCP tools** (when available): `codegraph_explore` answers most code questions in one call — the relevant symbols' verbatim source plus the call paths between them. `codegraph_node` returns one symbol's source + callers, or reads a whole file with line numbers. If the tools are listed but deferred, load them by name via tool search.
- **Shell** (always works): `codegraph explore "<symbol names or question>"` and `codegraph node <symbol-or-file>` print the same output.

If there is no `.codegraph/` directory, skip CodeGraph entirely — indexing is the user's decision.

<!-- CODEGRAPH_END -->
