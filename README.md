# Nonoka IM

Nonoka IM 是一个基于 [Kratos](https://github.com/go-kratos/kratos) v2 构建的 Go 即时通讯（IM）系统，采用**模块化单体 + 异步 job worker** 形态：Gateway 维护 WebSocket 长连接并提供 HTTP/gRPC API，MsgWorker 负责消息持久化、排序与推送，`agent-worker` 执行 AI Agent run，`bot-worker` 投递外部 bot Webhook；进程之间通过 Kafka 解耦。仓库同时提供官方 Web 客户端（Next.js）与 Go SDK，实现开箱即用的聊天体验。

## 核心特性

- **模块化服务骨架**：基于 Kratos 工具箱组织进程，API 协议使用 Protobuf 定义，同时生成 gRPC 与 HTTP 接口；不要求每个进程都暴露 HTTP/gRPC 或注册服务发现。
- **实时 WebSocket 接入**：客户端通过 WebSocket 进行认证、心跳、发送、拉取、ACK、已读回执等操作，使用统一的 Protobuf `Packet` 帧格式。
- **Gateway 与 MsgWorker 解耦**：Gateway 将上行消息投递至 Kafka 后立即响应；MsgWorker 异步消费、生成序列号、落库并推送。
- **多 Topic 模型**：统一使用 Topic 抽象单聊（`p2p_<uid1>_<uid2>`）、群聊（`grp_<groupId>`）与系统通知（`sys_<uid>`）。
- **分布式 ID 与序列号**：
  - `msg_id` 使用 Snowflake 生成，全局唯一。
  - `topic_seq` 由 MongoDB 的按 topic durable allocator 原子分配（P2P 每条、群聊每批一次）；Redis 只作为测试/嵌入模式的 fallback。每个消息持久化时使用分配到的连续 seq，Kafka rebalance 后不会复用低区间。
- **消息可靠性**：
  - 基于 `client_msg_id` + MongoDB 唯一索引实现幂等去重。
  - 单聊/系统推送失败时进入 Redis 延迟重试队列并按指数退避重试；群聊推送是 best-effort，丢失的帧由客户端按 `topic_seq` gap/pull 恢复。
  - 自动向发送方发送 Send Receipt，向在线接收方发送 Delivery Receipt。
- 支持消息撤回：发送方按 `topic_seq` 撤回，在线客户端收到 Recall Notice，离线拉取保留撤回状态；默认限制为 2 分钟，群聊撤回会向在线群成员实时广播，服务端仍会再次校验窗口和发送者权限。
- **Kafka 消费**：分区按部署配置（本地默认 3，demo 为 12）；消费者使用 keyed worker pool，在保持 topic 内有序的同时并行处理，失败消息本地重试后写入 `<topic>-dlq` 死信队列。
- **灵活分派策略**：DispatchService 支持一致性哈希（默认）与最小连接数策略，Gateway 节点通过 Redis 心跳自动发现。
- **官方 Web 客户端**：基于 Next.js 16 + TypeScript + Tailwind CSS + shadcn/ui 构建，支持单聊、群聊、用户搜索、会话列表与实时消息推送（[web/app](web/app)）。
- **Agent 平台**：直连 OpenAI-compatible provider（DeepSeek/OpenAI/OpenRouter/vLLM 等）；扁平模型目录保存 provider/base_url/key_ref，user/agent 每日与每月 runs/cost/token 配额、并发/工具轮次限制、可选 Redis rate limit、append-only 审计和可解释的 run 成本。
- **消息搜索与引用**：按 topic 做 keyword search。默认使用 MongoDB `content_text` fallback（零额外依赖），可切换 Meilisearch 获得更好的分词/排序，也可实现 `SearchIndex` 接入自定义后端；Meilisearch 索引通过 best-effort search outbox 维护，可由 `cmd/search-index` 重建。Agent `search_messages` 复用同一服务，回答通过 `agent_run_citations` 记录来源，聊天 UI 渲染 source chips 并可跳转原消息。未启用搜索时 API 返回 `SEARCH_UNAVAILABLE`，不影响 IM 收发。
- **运营可观测性**：Agent run/queue/tool/MCP/approval/stream metrics、OTLP trace（demo 默认 Jaeger）、Run detail trace link、Admin DLQ 列表与幂等批量 replay，以及 Prometheus 告警规则和可选通用 JSON webhook。
- **附件链路**：JWT 上传/下载 + 短 TTL 签名媒体 URL；Composer 支持粘贴/拖拽/多附件 tray；视觉模型走多模态 image part，非视觉模型明确降级。
- **Go SDK 与示例应用**：提供开箱即用的 Go SDK（[pkg/sdk](pkg/sdk)）以及完整聊天示例（[examples/chatapp](examples/chatapp)）。
- **External Bot SDK**：外部 bot 通过 bot token + 签名 Webhook 接收 mention/DM 事件，支持幂等发送、重试、投递日志和 ephemeral 流式回复；参考实现与协议说明位于 [pkg/botsdk](pkg/botsdk)，示例见 [examples/bot](examples/bot)。
- **Developer Console**：`/developer` 管理 bot、token、Webhook、投递日志与 quickstart。
- **多存储选型**：
  - PostgreSQL：用户、认证、会话摘要、Agent run/审批/用量/审计、外部 bot 投递。
  - Redis：会话、序列号、群组成员、网关发现、推送重试队列、Agent run 流。
  - MongoDB：消息体、Inbox、mention、历史记录与 topic 序列兜底。

## 技术栈

| 层级 | 技术 |
|------|------|
| 服务框架 | Go 1.25 + Kratos v2 |
| 协议 | Protobuf / gRPC / HTTP / WebSocket |
| 消息队列 | Kafka |
| 关系型数据 | PostgreSQL (GORM) |
| 缓存/会话 | Redis |
| 消息存储 | MongoDB |
| 消息搜索 | Meilisearch（可选） |
| Tracing | OpenTelemetry / Jaeger |
| 依赖注入 | Wire |
| 部署 | Docker / Docker Compose |
| 官方 Web 客户端 | Next.js 16 + TypeScript + Tailwind CSS + shadcn/ui |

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
        │              └──────────────► Redis (sessions / seq / dispatch)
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

`cmd/nonoka-im` 与 `cmd/msgworker` 是 IM 主链路；`agent-worker`、`bot-worker` 各自使用独立 Kafka consumer group，可独立扩缩容。所有长运行进程提供 `/metrics`，job worker 还提供 `/healthz`、`/readyz`。

## 项目结构

```text
.
├── api/im/v1                  # Protobuf API 定义（auth / message / dispatch / push / packet / agent / bot）
├── cmd
│   ├── nonoka-im              # 主服务入口：HTTP/gRPC API + WebSocket Gateway
│   ├── msgworker              # Kafka 消费、序列号、MongoDB 落库与推送
│   ├── agent-worker           # Agent run 消费、执行、审批与 sweeper
│   ├── bot-worker             # 外部 bot Webhook 事件消费与投递
│   ├── nonoka-migrate         # PostgreSQL schema 迁移
│   ├── authz-migrate          # OpenFGA 模型/历史数据回填
│   ├── search-index           # 从 MongoDB 重建可选 Meilisearch 索引
│   └── im-retention           # 可选的 IM 历史消息/收件箱保留期清理
├── internal
│   ├── im/                    # IM domain/app/storage/consumer/push/seq/search
│   ├── agent/                 # Agent domain/port/app/eino/tools/mcp/skills/worker
│   ├── bot/                   # 外部 bot domain/app/worker/delivery/stream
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
├── configs                    # 运行配置
├── docs                       # 当前设计/运维文档；历史文档在 docs/history/
├── test/integration           # 真实基础设施集成测试
├── docker-compose.yml         # include 包装：完整产品 demo（deploy/compose/demo.yml）
├── docker-compose.scale.yml   # include 包装：双网关 scale demo
├── docker-compose.cluster.yml # include 包装：Redis Cluster 压测栈
└── docker-compose.test.yml    # include 包装：测试依赖（PostgreSQL + Redis + Kafka + MongoDB + OpenFGA）
```

根目录的 `docker-compose*.yml` 只是薄 `include` 包装，实际拓扑位于 `deploy/compose/`；既有 `docker compose -f ...` 命令与 `make` 目标保持不变。每个拓扑使用独立的 repo 专属 Compose project（`nonoka-im-demo` / `nonoka-im-scale` / `nonoka-im-cluster` / `nonoka-im-test`），避免与机器上其他 Compose 项目冲突，也避免卷互相污染。从旧版本升级时请先按 `deploy/compose/README.md` 清理一次旧的 `nonoka-im` project 容器和卷。

## 快速开始

### 1. 一键启动完整栈

```bash
make demo
```

该命令构建并启动 PostgreSQL、Redis、MongoDB、Kafka、OpenFGA、`nonoka-im`、`msgworker`、`agent-worker`、`bot-worker` 与 Web 前端。前端在 <http://localhost:3001>，后端 HTTP 在 <http://localhost:8000>。停止并清理：

```bash
make demo-down
```

首次构建需要能访问 Go 模块代理（Dockerfile 默认使用 goproxy.cn，可用 `--build-arg GOPROXY=...` 覆盖）与 npm registry。如果宿主端口被占用，可以只改映射端口：

```bash
NONOKA_HTTP_PORT=8001 NONOKA_GRPC_PORT=9003 NONOKA_WEB_PORT=3010 NONOKA_POSTGRES_PORT=55432 \
  docker compose -f docker-compose.yml up -d --build
```

在仓库根目录的 `.env` 设置 `DEEPSEEK_API_KEY` 后，Agent 才能调用模型。模型目录保存 provider、base URL、上游 model key 与环境变量引用（`key_ref`），provider key 的值只存在于进程环境；`nonoka-im` 管理台与 `agent-worker` 必须拿到同一个 secret。没有 key 时 IM 仍可正常使用，Agent 只会在运行时报告模型不可用。Web 的 **Operator Console**（`/admin`）可创建/编辑/probe 模型、查看配额/用量、审计、MCP 与 Skill。默认 bootstrap 模型为 `deepseek-flash`，可用 `LLM_BOOTSTRAP_*` 覆盖。

平台管理员通过 `AGENT_ADMIN_USER_IDS=<user-id>` 指定，启动时幂等写入 OpenFGA `platform:global#admin`。注册用户后可重启 `nonoka-im` 让该用户获得平台管理权限：

```bash
AGENT_ADMIN_USER_IDS=<user-id> docker compose -f docker-compose.yml up -d nonoka-im
```

启动后打开 Web 的 **Agents** 页面创建并发布 Agent，再在私聊或已授权的群聊中触发它。

### 2. 本地开发：只启动基础设施

```bash
# PostgreSQL、Redis、MongoDB、ZooKeeper、Kafka、OpenFGA（可选 Jaeger）
docker compose -f docker-compose.yml up -d \
  postgres redis mongodb zookeeper kafka \
  openfga-postgres openfga-migrate openfga jaeger

# demo 的 Kafka 允许自动建 topic；手动运行时显式创建消息 topic
docker exec nonoka_kafka kafka-topics \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic im-messages \
  --partitions 3 --replication-factor 1
```

### 3. 构建并启动后端

```bash
make build
```

`configs/config.local-infra.yaml` 直连上面的 demo 容器端口（PostgreSQL `nonoka/nonoka`、Redis 6380、MongoDB rs0 27017、Kafka 9092），搜索使用 MongoDB fallback，不依赖 Meilisearch。

```bash
# 终端 1：HTTP/gRPC API + WebSocket Gateway
OPENFGA_API_URL=http://127.0.0.1:8080 \
OPENFGA_API_TOKEN=nonoka-openfga-dev-key \
OPENFGA_AUTO_BOOTSTRAP=true \
./bin/nonoka-im -conf ./configs/config.local-infra.yaml

# 终端 2：消息消费、落库与推送
./bin/msgworker -conf ./configs/config.local-infra.yaml
```

- HTTP API: [http://localhost:8000](http://localhost:8000)
- gRPC: `localhost:9002`
- WebSocket: `ws://localhost:8000/ws`
- Prometheus: [http://localhost:8000/metrics](http://localhost:8000/metrics)

> MsgWorker 通过 `server.grpc.addr` 或 `GATEWAY_GRPC_ADDR` 找到 Gateway；Agent / bot worker 分别使用 `configs/agent-worker.yaml` 与 `configs/bot-worker.yaml`，并读取各自的 Kafka consumer group。

OpenFGA 的开发 Compose 会自动创建或复用名为 `nonoka-im` 的 store，并写入仓库内的授权模型。生产环境应关闭 `OPENFGA_AUTO_BOOTSTRAP`，改用部署 Secret 固定 `OPENFGA_STORE_ID` 和 `OPENFGA_MODEL_ID`。

### 4. 启动 Web 前端（本地开发）

`make demo` / `make demo-scale` 已包含 OpenFGA、后端、消息工作者和 Web 前端容器；以下步骤仅用于本地开发调试：

```bash
# 本地 pnpm dev 使用 Next.js 默认的 3000 端口；make demo 的 Web 容器映射在 3001。
cd web/app
pnpm install
NEXT_PUBLIC_API_BASE_URL=http://127.0.0.1:8000 pnpm dev

# 如需固定到 3001（与 demo 一致）：
pnpm dev -- -p 3001
```

本地开发默认打开 [http://localhost:3000](http://localhost:3000)；`make demo` 的 Web 前端在 [http://localhost:3001](http://localhost:3001)，可通过 `NONOKA_WEB_PORT` 调整宿主机映射端口。

打开浏览器注册/登录后即可开始单聊或群聊。前端开发详情请参考 [web/app/README.md](web/app/README.md)。如果浏览器提示 `Failed to fetch` 或 `ERR_CONNECTION_REFUSED`，先检查后端是否监听 `127.0.0.1:8000`；这表示服务尚未启动，不是账号校验失败。

### 5. 运行 SDK 示例

```bash
cd examples/chatapp
go run ./cmd/client
```

示例默认连接 `make demo` 的 `:8000`；如果连接 `make demo-scale` 的 nginx（`:18000`），用 `CHAT_BASE_URL`、`CHAT_HTTP_ADDR` 和 `CHAT_GATEWAY_WS` 覆盖。更多 SDK 用法请参考 [pkg/sdk/README.md](pkg/sdk/README.md)。

### 示例演示：多 Worker 消费组扩容

`msgworker` 是独立进程，多个实例共享 `consumer_group`，Kafka 会按 partition 自动分配负载。项目提供了多实例演示入口：

```bash
make demo-scale
docker compose -f docker-compose.scale.yml ps
docker compose -f docker-compose.scale.yml logs -f msgworker
```

该演示同时启动两个 gateway（nginx 负载均衡在 `http://localhost:18000`）与 Web 前端（`http://localhost:3001`），可直接注册两个账号互发消息验证跨网关节点投递。演示环境仍使用单 Kafka broker + 12 分区（`KAFKA_IM_PARTITIONS`）以降低资源占用；生产环境应扩展 broker 数量并将副本因子提高到 3。停止任一 worker 后，Kafka 会触发再均衡，其分区会被其他 worker 接管；消息并发还受 `msgworker.consumer_workers` 等 keyed worker 参数控制，不再与 partition 数一一对应。

## 已知限制

- 撤回目前按发送方 + `topic_seq` 授权；P2P 和群聊在线成员会收到通知，离线客户端在拉取历史消息时看到撤回状态。
- Compose 拓扑是开发/演示参考，不是生产编排；demo 使用单 Kafka broker、12 分区、单副本，生产环境应提高 broker/副本数并配置监控、认证与保留策略。仓库当前不提供 Helm/Kubernetes 清单。
- 消息搜索默认使用 MongoDB fallback，可切换 Meilisearch 或自定义后端；未启用搜索时搜索 API 返回 `SEARCH_UNAVAILABLE`，不影响 IM 收发。详见 [docs/search-backend.md](docs/search-backend.md)。
- Agent 运行依赖已配置的 OpenAI-compatible provider key；没有 `DEEPSEEK_API_KEY`（或对应 `key_ref`）时 Agent run 会失败，IM 主链路不受影响。
- IM 历史保留默认不删除；需要时显式运行 `make im-retention`（`RETENTION_DAYS` / `RETENTION_DRY_RUN`）。WebSocket 消息限流是 per-connection，多设备会叠加；gateway 会按账号限制连接数，账号级消息配额仍应由接入层或身份层限制。
- 集成测试依赖 PostgreSQL、Redis、MongoDB、Kafka、OpenFGA；CI 会启动测试依赖并跑完整 `go test ./...`，本地完整门禁请运行 `make test`。

## WebSocket 协议

客户端与 Gateway 之间通过二进制 WebSocket 帧传输统一的 `Packet` Protobuf 消息。

```protobuf
message Packet {
  Command cmd = 1;      // HEARTBEAT / AUTH / PUBLISH / ACK / PULL / ...
  uint64 seq = 2;       // 请求-响应关联序号
  oneof payload {       // 根据 cmd 选择具体消息体
    AuthRequest auth_req = 10;
    AuthResponse auth_resp = 11;
    SendMessageRequest send_req = 20;
    SendMessageReply send_reply = 21;
    PullRequest pull_req = 30;
    PullReply pull_reply = 31;
    AckRequest ack_req = 40;
    AckBatchRequest ack_batch_req = 41;       // CMD_ACK_BATCH
    NotifyBatch notify_batch = 51;            // CMD_NOTIFY_BATCH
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

消息推送使用 `CMD_NOTIFY_BATCH`（每个 topic batch 一个 frame），客户端用 `CMD_ACK_BATCH` 批量确认；Agent run 流使用 `CMD_AGENT_RUN_EVENT_BATCH`，外部 bot 流式回复使用 `CMD_BOT_STREAM_EVENT`。

完整协议定义见 [api/im/v1/packet.proto](api/im/v1/packet.proto)。

## HTTP API

由 Protobuf 自动生成，主要接口包括：

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/v1/auth/register` | 用户注册 |
| POST | `/v1/auth/login` | 用户登录，返回 JWT Token |
| GET  | `/v1/dispatch/gateway` | 获取推荐的 WebSocket 网关地址 |
| POST | `/v1/message/send` | HTTP 方式发送消息 |
| GET  | `/v1/message/pull` | 拉取离线/历史消息 |

完整 OpenAPI 定义见 [openapi.yaml](openapi.yaml)。该文件由 `make api` 从 proto 生成，只覆盖 protobuf 定义的 HTTP 路由；文件/媒体上传下载、bot 运行时、`/v1/admin/gateways` 以及 health/metrics/pprof/WebSocket 等手写路由不在其中，清单见 [docs/api-contract.md §9](docs/api-contract.md#9-未包含在-openapiyaml-的手写路由)。不要手工编辑生成的 `openapi.yaml`。

## Web 客户端

项目提供官方 Web 客户端，基于 Next.js 16 App Router 构建：

| 功能 | 说明 |
|------|------|
| 认证 | 注册、登录、JWT Token 持久化 |
| 单聊 | 实时收发文本消息、历史消息拉取、消息状态（sending/sent/delivered/read） |
| 群聊 | 创建群聊、搜索用户、群成员消息广播 |
| 会话列表 | 显示最近会话、最后消息预览、未读数、群名称 |
| 实时通信 | WebSocket 二进制 Protobuf 帧，支持心跳、断线重连、ACK、已读回执 |

前端目录：[web/app](web/app)。

## Go SDK 快速示例

```go
import (
    "context"
    "fmt"
    "time"

    "github.com/fyerfyer/nonoka-im/pkg/sdk"
)

rt := sdk.DefaultRealtimeConfig()
rt.GatewayURLs = []string{"ws://localhost:8000/ws"}
rt.DeviceID = "device-1"

client, err := sdk.New(sdk.Config{
    BaseURL:     "http://localhost:8000",
    TokenSource: sdk.StaticToken("<jwt-token>"),
    Realtime:    rt,
})
if err != nil {
    log.Fatal(err)
}
defer client.Close()

ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
if err := client.Connect(ctx); err != nil {
    log.Fatal(err)
}

conv := client.Conversations.Get(sdk.P2PTopic(1, 2))
conv.SetOnMessage(func(msg *sdk.Message) {
    fmt.Printf("收到消息: %s\n", string(msg.Content))
})

result, err := conv.SendText(ctx, "你好!")
if err != nil {
    log.Fatal(err)
}
fmt.Printf("发送成功: msg_id=%d topic_seq=%d confirmed=%v\n",
    result.MessageID, result.TopicSeq, result.Confirmed)
```

更多选项与 API 参考见 [pkg/sdk/README.md](pkg/sdk/README.md)。

## 测试

项目使用集成测试覆盖核心链路。测试依赖通过 Docker Compose 启动。

```bash
# 启动测试依赖
make test-deps-up

# 运行全部测试
make test
make test-sdk-import   # 外部 module 导入 SDK 的 smoke test

# 若宿主机 8081 已被占用，可换 OpenFGA 测试端口
OPENFGA_TEST_PORT=18081 NONOKA_TEST_OPENFGA_URL=http://127.0.0.1:18081 make test

# 单独运行分组测试
make test-auth
make test-gateway
make test-gateway-concurrent
make test-kafka

# 停止测试依赖
make test-deps-down
```

测试覆盖场景包括：

- 用户注册 / 登录 / JWT 鉴权
- WebSocket 连接、认证、心跳
- 单聊 / 群聊消息发送与推送
- 离线消息拉取与排序
- 并发连接与广播
- SDK 自动重连、消息去重、回执
- Kafka 端到端消息投递

## 配置说明

默认配置位于 [configs/config.yaml](configs/config.yaml)，关键字段说明（完整 schema 见 `internal/conf` 的 proto 定义）：

```yaml
server:
  http:
    addr: 0.0.0.0:8000
  grpc:
    addr: 0.0.0.0:9002
data:
  database:
    driver: postgres
    source: host=127.0.0.1 user=postgres password=root dbname=nonoka_im port=5432 sslmode=disable
  redis:
    addr: 127.0.0.1:6379
  mongodb:
    uri: mongodb://127.0.0.1:27017
    database: nonoka_im
    write_concern: majority
  kafka:
    brokers:
      - 127.0.0.1:9092
    topic: im-messages
    consumer_group: msgworker-group
dispatch:
  strategy: "consistent_hash"   # consistent_hash / least_connections
  heartbeat_interval: 10s
  node_ttl: 30s
gateway:
  heartbeat_interval: 30s
  heartbeat_timeout: 90s
  read_timeout: 60s
auth:
  jwt_secret: "change-me-in-production"
  token_ttl: 86400s
```

## 部署

### Docker 镜像

Dockerfile 的默认命令只加载 `/data/conf/config.yaml`。Kratos 的 file source 会合并目录中的每个文件，因此不要把整个 `configs/` 目录当作单个配置挂载，否则 `config.docker.yaml`、`config.scale.yaml` 等覆盖文件也会被读入：

```bash
docker build -t nonoka-im .
docker run --rm -p 8000:8000 -p 9002:9002 \
  -v "$(pwd)/configs/config.yaml:/data/conf/config.yaml:ro" \
  nonoka-im
```

上面的配置指向宿主机 `127.0.0.1` 上的基础设施，运行容器时需要改成容器可达的地址；完整的 demo/scale 拓扑请使用 `make demo` / `make demo-scale`（Compose 会显式传入 `-conf /data/conf/config.docker.yaml` 等单文件路径）。

### 多 Gateway 节点

部署多个 Gateway 节点时，需要：

1. 每个节点的 `node_id` 唯一（默认使用 hostname）。
2. 配置 `dispatch.gateways` 静态列表，或依赖 Redis 心跳自动发现。
3. 前端调用 `/v1/dispatch/gateway` 获取应连接的 Gateway 地址。
4. MsgWorker 配置 `GATEWAY_GRPC_ADDR` 指向可用的 Gateway gRPC 地址。

### 水平扩展与容量规划

- 一键 scale 栈：`make demo-scale`（2 Gateway + N MsgWorker + 3 节点 Mongo RS + Nginx）。
- 部署拓扑、Kafka 分区、MongoDB 分片 key、PostgreSQL 连接预算和 PgBouncer 说明见
  [`deploy/compose/README.md`](deploy/compose/README.md)。
- MsgWorker 的消费并发不再受 Kafka partition 数限制：`msgworker.consumer_workers`、
  `consumer_inflight_per_worker`、`group_fanout_lanes` / `group_fanout_min_users` 和
  `conversation_workers` 控制持久化、群推送有序 lane 与 conversation 合并的并发；
  按 CPU/Mongo/PG 余量调整。
- 群消息推送使用 `CMD_NOTIFY_BATCH` / `CMD_ACK_BATCH`：一个 batch 对每个用户只发一个
  frame，客户端只回一个 ACK frame；1000 人群默认按 recipient hash 拆成 4 条有序 lane。
  设计与容量结论见 [`docs/hot-group-fanout.md`](docs/hot-group-fanout.md)。
- 纯性能门禁用 `make demo-perf`（不启动 web/agent/bot/search/jaeger，Kafka 4 CPU），
  再用 `PROFILE=1 ./scripts/perf-gates.sh` 抓 pprof/cgroup；运行手册见
  [`docs/perf-gates-2026-12.md`](docs/perf-gates-2026-12.md)，方法与本仓库报告索引见
  [`docs/benchmarks.md`](docs/benchmarks.md)。
- 所有进程共享 `INTERNAL_PUSH_TOKEN`；Gateway 对内部 PushService fail closed。
- Redis 支持 `single` / `sentinel` / `cluster`：设置 `data.redis.mode`、`addrs`、`master_name`；
  开发用 Sentinel 模板见 `deploy/compose/redis-sentinel.yml`。
- 生产环境请设置 `OBSERVABILITY_PPROF_TOKEN` 或 `OBSERVABILITY_PPROF_DISABLED=1`，
  可选 `OBSERVABILITY_METRICS_TOKEN` 保护 `/metrics`；设置 `NONOKA_ENV=production`
  后 gateway 会拒绝已发布的 demo JWT secret，agent-worker / bot-worker / msgworker 也会拒绝
  `AGENT_WORKER_JWT_SECRET`、`AGENT_SECRET_KEY`、`BOT_SECRET_KEY`、`INTERNAL_PUSH_TOKEN`
  的 demo/弱值。
- 日常部署、健康检查、容量与已知限制见 [`docs/operations.md`](docs/operations.md)。
- P2P/群聊压测基线、复现命令与调优前后对比见
  [`test/loadtest/PERFORMANCE_REPORT_2026-11.md`](test/loadtest/PERFORMANCE_REPORT_2026-11.md)。

## 开发

### 生成代码

修改 `api/**/*.proto` 或 `internal/**/*.proto` 后：

```bash
make api       # 生成 API 的 pb.go / http / grpc / openapi
make config    # 生成内部配置 pb.go
make generate  # 执行 go generate + go mod tidy
make all       # 执行以上全部
make check-wire # 只重生成 cmd/nonoka-im/wire_gen.go 并检查 git diff
```

### 生成 Wire 依赖注入

```bash
cd cmd/nonoka-im
go run github.com/google/wire/cmd/wire@latest
```

或安装后执行：

```bash
go install github.com/google/wire/cmd/wire@latest
cd cmd/nonoka-im && wire
```

## 相关文档

- [架构与包边界](docs/architecture.md)
- [API 契约](docs/api-contract.md)
- [External Bot 协议](docs/bot-protocol.md)
- [运维、健康检查与已知限制](docs/operations.md)
- [Benchmark 方法与报告索引](docs/benchmarks.md)
- [群消息 fan-out 设计](docs/hot-group-fanout.md)
- [消息搜索后端](docs/search-backend.md)
- [PostgreSQL / PgBouncer 容量](docs/pgbouncer-sizing.md)
- [Go SDK 使用说明](pkg/sdk/README.md)
- [External Bot SDK 与协议说明](pkg/botsdk/README.md)
- [External Bot 示例](examples/bot/main.go)
- [发布检查清单](docs/release.md)
- [贡献指南](CONTRIBUTING.md) / [行为准则](CODE_OF_CONDUCT.md) / [安全策略](SECURITY.md)
- [历史重构与审查文档](docs/history/README.md)

## 许可证

[MIT](LICENSE)
