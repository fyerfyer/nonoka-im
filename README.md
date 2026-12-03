# Nonoka IM

Nonoka IM 是一个基于 [Kratos](https://github.com/go-kratos/kratos) 微服务框架构建的即时通讯（IM）系统。它采用 Gateway + MsgWorker 分离架构：Gateway 专注维护 WebSocket 长连接，MsgWorker 负责消息的持久化、排序与推送，两者通过 Kafka 解耦。项目同时提供官方 Web 客户端（Next.js），实现开箱即用的聊天体验。

## 核心特性

- **微服务骨架**：基于 Kratos，API 协议使用 Protobuf 定义，同时生成 gRPC 与 HTTP 接口。
- **纯 WebSocket 接入**：客户端通过 WebSocket 进行认证、心跳、发送、拉取、ACK、已读回执等操作，使用统一的 Protobuf `Packet` 帧格式。
- **Gateway 与 MsgWorker 解耦**：Gateway 将上行消息投递至 Kafka 后立即响应；MsgWorker 异步消费、生成序列号、落库并推送。
- **多 Topic 模型**：统一使用 Topic 抽象单聊（`p2p_<uid1>_<uid2>`）、群聊（`grp_<groupId>`）与系统通知（`sys_<uid>`）。
- **分布式 ID 与序列号**：
  - `msg_id` 使用 Snowflake 生成，全局唯一。
  - `topic_seq` 使用 Redis `INCR` + Lua 脚本保证每个 Topic 内单调递增，并备份到 MongoDB 兜底。
- **消息可靠性**：
  - 基于 `client_msg_id` + MongoDB 唯一索引实现幂等去重。
  - 推送失败时进入 Redis 延迟重试队列，按指数退避重试。
  - 自动向发送方发送 Send Receipt，向在线接收方发送 Delivery Receipt。
- 支持消息撤回：发送方按 `topic_seq` 撤回，在线客户端收到 Recall Notice，离线拉取保留撤回状态。
- 撤回默认限制为 2 分钟；群聊撤回会向在线群成员实时广播，服务端仍会再次校验窗口和发送者权限。
  - Kafka 默认 3 分区；消费者按分区并行处理，失败消息本地重试后写入 `<topic>-dlq` 死信队列。
- **灵活分派策略**：DispatchService 支持一致性哈希（默认）与最小连接数策略，Gateway 节点通过 Redis 心跳自动发现。
- **官方 Web 客户端**：基于 Next.js 16 + TypeScript + Tailwind CSS + shadcn/ui 构建，支持单聊、群聊、用户搜索、会话列表与实时消息推送（[web/app](web/app)）。
- **Agent 平台**：直连 OpenAI-compatible provider（DeepSeek/OpenAI/OpenRouter/vLLM 等）；扁平模型目录保存 provider/base_url/key_ref，user/agent 每日与每月 runs/cost/token 配额、并发/工具轮次限制、可选 Redis rate limit、append-only 审计和可解释的 run 成本。
- **消息搜索与引用**：按 topic 做 keyword search。默认使用 MongoDB `content_text` fallback（零额外依赖），可切换 Meilisearch 获得更好的分词/排序，也可实现 `SearchIndex` 接入自定义后端；消息写入通过事务 outbox 同步 Meilisearch 索引。Agent `search_messages` 复用同一服务，回答通过 `agent_run_citations` 记录来源，聊天 UI 渲染 source chips 并可跳转原消息。未启用搜索时 API 返回 `SEARCH_UNAVAILABLE`，不影响 IM 收发。
- **运营可观测性**：Agent run/queue/tool/MCP/approval/stream metrics、OTLP trace（demo 默认 Jaeger）、Run detail trace link、Admin DLQ 列表与幂等批量 replay，以及 Prometheus 告警规则和可选通用 JSON webhook。
- **附件链路**：JWT 上传/下载 + 短 TTL 签名媒体 URL；Composer 支持粘贴/拖拽/多附件 tray；视觉模型走多模态 image part，非视觉模型明确降级。
- **Go SDK 与示例应用**：提供开箱即用的 Go SDK（[pkg/sdk](pkg/sdk)）以及完整聊天示例（[examples/chatapp](examples/chatapp)）。
- **External Bot SDK**：外部 bot 通过 bot token + 签名 Webhook 接收 mention/DM 事件，支持幂等发送、重试、投递日志和 ephemeral 流式回复；参考实现位于 [pkg/botsdk](pkg/botsdk)，协议见 [docs/bot-protocol.md](docs/bot-protocol.md)，示例见 [examples/bot](examples/bot)。
- **Developer Console**：`/developer` 管理 bot、token、Webhook、投递日志与 quickstart。
- **多存储选型**：
  - PostgreSQL：用户、认证数据。
  - Redis：会话、序列号、群组成员、网关发现、消息状态、推送重试队列。
  - MongoDB：消息体、Inbox、历史记录。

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
┌─────────────────────────────────────────────────────────────────────┐
│                           Client (Go SDK / JS / App)                 │
└─────────────────────────────────┬───────────────────────────────────┘
                                  │
                                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│  HTTP API                  │  WebSocket Gateway                      │
│  - POST /v1/auth/register  │  - 长连接管理                            │
│  - POST /v1/auth/login     │  - 心跳 / 认证                           │
│  - GET  /v1/dispatch/gateway│  - 上行消息 → Kafka                     │
│  - POST /v1/message/send   │  - 下行推送 / ACK / Receipt             │
│  - GET  /v1/message/pull   │                                         │
└──────────────┬───────────────────────────────┬───────────────────────┘
               │                               │
               ▼                               ▼
        ┌─────────────┐              ┌──────────────────┐
        │  PostgreSQL │              │  Redis           │
        │  (users)    │              │  (session/seq)   │
        └─────────────┘              └────────┬─────────┘
                                              │
                                              ▼
                                    ┌──────────────────┐
                                    │   Kafka          │
                                    │   im-messages    │
                                    └────────┬─────────┘
                                             │
                                             ▼
                              ┌──────────────────────────┐
                              │      MsgWorker           │
                              │  - 生成 msg_id/topic_seq │
                              │  - MongoDB 落库          │
                              │  - 在线用户推送          │
                              │  - 推送失败重试          │
                              └────────────┬─────────────┘
                                           │
                                           ▼
                              ┌──────────────────────────┐
                              │       MongoDB            │
                              │  (messages / inbox)      │
                              └──────────────────────────┘
```

## 项目结构

```text
.
├── api/im/v1                  # Protobuf API 定义（auth / message / dispatch / push / packet）
├── cmd
│   ├── nonoka-im              # 主服务入口：HTTP/gRPC API + WebSocket Gateway
│   ├── msgworker              # 消息工作者入口：消费 Kafka、落库、推送
│   ├── agent-worker           # Agent run 消费、执行、审批与 sweeper
│   └── bot-worker             # 外部 bot Webhook 事件消费与投递
├── internal
│   ├── biz                    # 业务用例层（auth / group / conversation 等）
│   ├── conf                   # 配置 Protobuf 与解析
│   ├── data                   # 数据访问层（PostgreSQL / Redis / MongoDB）
│   ├── gateway                # WebSocket Gateway 实现
│   ├── msgworker              # Kafka 消费、序列号、存储、推送、重试
│   ├── server                 # HTTP / gRPC 服务器注册
│   └── service                # Kratos Service 实现（auth / message / dispatch / push / group / conversation）
├── pkg/sdk                    # Go SDK（人类/Agent 客户端）
├── pkg/botsdk                 # Go External Bot SDK
├── examples/chatapp           # 完整聊天示例
├── web/app                    # 官方 Web 客户端（Next.js App Router）
│   ├── app                    # 页面路由（登录、注册、聊天）
│   ├── components             # React 组件（聊天、认证、UI）
│   ├── hooks                  # 业务 Hooks（实时连接、会话、列表）
│   ├── lib                    # API 封装、WebSocket 客户端、Protobuf 生成代码
│   ├── stores                 # Zustand 全局状态（auth、chat）
│   └── types                  # TypeScript 类型
├── deploy/compose             # Compose 拓扑定义（demo/scale/cluster/test）与部署参考
├── configs                    # 配置文件
├── test/integration           # 集成测试
├── docker-compose.yml         # include 包装：完整产品 demo（deploy/compose/demo.yml）
├── docker-compose.scale.yml   # include 包装：双网关 scale demo
├── docker-compose.cluster.yml # include 包装：Redis Cluster 压测栈
└── docker-compose.test.yml    # include 包装：测试依赖（PostgreSQL + Redis + Kafka + MongoDB）
```

根目录的 `docker-compose*.yml` 只是薄 `include` 包装，实际拓扑位于 `deploy/compose/`；既有 `docker compose -f ...` 命令与 `make` 目标保持不变。每个拓扑使用独立的 repo 专属 Compose project（`nonoka-im-demo` / `nonoka-im-scale` / `nonoka-im-cluster` / `nonoka-im-test`），避免与机器上其他 Compose 项目冲突，也避免卷互相污染。从旧版本升级时请先按 `deploy/compose/README.md` 清理一次旧的 `nonoka-im` project 容器和卷。

## 快速开始

### 1. 启动基础设施

```bash
# 启动 PostgreSQL、Redis、MongoDB、ZooKeeper、Kafka 和 OpenFGA
docker compose -f docker-compose.yml up -d postgres redis mongodb zookeeper kafka openfga-postgres openfga-migrate openfga
```

> 若需要一键启动全部后端服务、中间件依赖与 Web 前端，可使用 `make demo`（停止并清理用 `make demo-down`），前端访问 <http://localhost:3001>。首次构建需要可访问 Go 模块代理（Dockerfile 默认使用 goproxy.cn，可用 `--build-arg GOPROXY=...` 覆盖）与 npm registry。

也可以直接启动完整的默认 Compose：

```bash
docker compose -f docker-compose.yml up -d --build
```

如果本机的 `3000` 或 `5432` 已被其他服务占用，可以只改变宿主机映射端口，容器内部地址无需修改：

```bash
NONOKA_HTTP_PORT=8001 NONOKA_GRPC_PORT=9003 NONOKA_WEB_PORT=3010 NONOKA_POSTGRES_PORT=55432 \
  docker compose -f docker-compose.yml up -d --build
```

在仓库根目录的 `.env` 设置 `DEEPSEEK_API_KEY` 后执行 `make demo`。该栈不再包含独立 LLM gateway：agent-worker 直连 provider 的 OpenAI-compatible API。模型目录保存 provider、base URL、上游 model key 与环境变量引用（`key_ref`），provider key 的值只存在于进程环境。`agent-worker` 运行时需要该 key；`nonoka-im` 管理台也用同一个环境变量展示 key readiness，生产部署应把同一 secret 注入这两个进程。Web 的 **Operator Console**（`/admin`）可创建/编辑/probe 模型、查看配额/用量、审计、MCP 与 Skill。默认 bootstrap 模型为 `deepseek-flash`，可用 `LLM_BOOTSTRAP_*` 覆盖。

平台管理员通过 `AGENT_ADMIN_USER_IDS=<user-id>` 指定，启动时写入 OpenFGA `platform:global#admin`。注册用户后可重启 `nonoka-im` 让该用户获得平台管理权限：

```bash
AGENT_ADMIN_USER_IDS=<user-id> docker compose -f docker-compose.yml up -d nonoka-im
```

启动后打开 Web 的 **Agents** 页面创建并发布 Agent，再在私聊或已授权的群聊中触发它。

### 2. 初始化 Kafka Topic

```bash
docker exec nonoka_kafka kafka-topics \
  --bootstrap-server 127.0.0.1:9092 \
  --create --topic im-messages \
  --partitions 1 --replication-factor 1
```

### 3. 构建后端

```bash
make build
```

### 4. 启动主服务

```bash
OPENFGA_API_URL=http://127.0.0.1:8080 \
OPENFGA_AUTO_BOOTSTRAP=true \
./bin/nonoka-im -conf ./configs/config.yaml
```

- HTTP API: [http://localhost:8000](http://localhost:8000)
- gRPC: `localhost:9002`
- WebSocket: `ws://localhost:8000/ws`

### 5. 启动 MsgWorker

```bash
./bin/msgworker -conf ./configs/config.yaml
```

> MsgWorker 依赖 `GATEWAY_GRPC_ADDR` 环境变量或配置中的 `server.grpc.addr` 来连接 Gateway 进行推送。

### 6. 启动 Web 前端（本地开发）

`make demo` / `make demo-scale` 已包含 OpenFGA、后端、消息工作者和 Web 前端容器；以下步骤仅用于本地开发调试：

```bash
cd web/app
pnpm install
NEXT_PUBLIC_API_BASE_URL=http://127.0.0.1:8000 pnpm dev
```

前端默认运行在 [http://localhost:3001](http://localhost:3001)。如果端口被占用，可通过 `NONOKA_WEB_PORT` 调整。

打开浏览器注册/登录后即可开始单聊或群聊。前端开发详情请参考 [web/app/README.md](web/app/README.md)。如果浏览器提示 `Failed to fetch` 或 `ERR_CONNECTION_REFUSED`，先检查后端是否监听 `127.0.0.1:8000`；这表示服务尚未启动，不是账号校验失败。

OpenFGA 的开发 Compose 会自动创建或复用名为 `nonoka-im` 的 store，并写入仓库内的授权模型。生产环境应关闭 `OPENFGA_AUTO_BOOTSTRAP`，改用部署 Secret 固定 `OPENFGA_STORE_ID` 和 `OPENFGA_MODEL_ID`。

### 7. 运行 SDK 示例

```bash
cd examples/chatapp
go run ./cmd/client
```

更多 SDK 用法请参考 [pkg/sdk/README.md](pkg/sdk/README.md)。

### 示例演示：多 Worker 消费组扩容

`msgworker` 是独立进程，多个实例共享 `consumer_group`，Kafka 会按 partition 自动分配负载。项目提供了三实例演示入口：

```bash
make demo-scale
docker compose -f docker-compose.scale.yml ps
docker compose -f docker-compose.scale.yml logs -f msgworker
```

该演示同时启动两个 gateway（nginx 负载均衡在 `http://localhost:18000`）与 Web 前端（`http://localhost:3001`），可直接注册两个账号互发消息验证跨网关节点投递。

演示环境仍使用单 Kafka broker + 3 分区以降低资源占用；生产环境应扩展 broker 数量并将副本因子提高到 3。停止任一 worker 后，Kafka 会触发再均衡，其分区会被其他 worker 接管。

## 已知限制

- 撤回目前按发送方 + `topic_seq` 授权；P2P 和群聊在线成员会收到通知，离线客户端在拉取历史消息时看到撤回状态。
- Kafka Compose 示例使用单 broker、3 分区、单副本，生产环境应提高 broker/副本数并配置监控、认证与保留策略。
- 集成测试依赖 PostgreSQL、Redis、MongoDB、Kafka；CI 的基础 Go 检查默认不启动外部依赖，完整集成测试请运行 `make test`。

## WebSocket 协议

客户端与 Gateway 之间通过二进制 WebSocket 帧传输统一的 `Packet` Protobuf 消息。

```protobuf
message Packet {
  Command cmd = 1;      // HEARTBEAT / AUTH / PUBLISH / ACK / PULL / NOTIFY / ...
  uint64 seq = 2;       // 请求-响应关联序号
  oneof payload {       // 根据 cmd 选择具体消息体
    AuthRequest auth_req = 10;
    AuthResponse auth_resp = 11;
    SendMessageRequest send_req = 20;
    SendMessageReply send_reply = 21;
    PullRequest pull_req = 30;
    PullReply pull_reply = 31;
    AckRequest ack_req = 40;
    MessagePush notify = 50;
    ReadReceipt read_receipt = 60;
    DeliveryReceipt delivery_receipt = 70;
    SendReceipt send_receipt = 80;
    ErrorResponse error = 99;
  }
}
```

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

完整 OpenAPI 定义见 [openapi.yaml](openapi.yaml)。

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

默认配置位于 [configs/config.yaml](configs/config.yaml)，关键字段说明：

```yaml
server:
  http:
    addr: 0.0.0.0:8000
  grpc:
    addr: 0.0.0.0:9000
data:
  database:
    driver: postgres
    source: host=127.0.0.1 user=postgres password=root dbname=nonoka_im port=5432 sslmode=disable
  redis:
    addr: 127.0.0.1:6379
  mongodb:
    uri: mongodb://127.0.0.1:27017
    database: nonoka_im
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
  token_ttl: 168h
```

## 部署

### Docker 镜像

```bash
docker build -t nonoka-im .
docker run --rm -p 8000:8000 -p 9000:9000 -v $(pwd)/configs:/data/conf nonoka-im
```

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
- MsgWorker 的消费并发不再受 Kafka partition 数限制：`msgworker.persist_workers`、
  `mailbox_queue_size`、`group_fanout_lanes` / `group_fanout_min_users` 和
  `conversation_workers` 控制持久化、群推送有序 lane 与 conversation 合并的并发；
  按 CPU/Mongo/PG 余量调整。
- 群消息推送使用 `CMD_NOTIFY_BATCH` / `CMD_ACK_BATCH`：一个 batch 对每个用户只发一个
  frame，客户端只回一个 ACK frame；1000 人群默认按 recipient hash 拆成 4 条有序 lane。
  设计与容量结论见 [`docs/hot-group-fanout.md`](docs/hot-group-fanout.md)。
- 纯性能门禁用 `make demo-perf`（不启动 web/agent/bot/search/jaeger，Kafka 4 CPU），
  再用 `PROFILE=1 ./scripts/perf-gates.sh` 抓 pprof/cgroup；结果见
  [`docs/perf-gates-2026-12.md`](docs/perf-gates-2026-12.md)。
- 所有进程共享 `INTERNAL_PUSH_TOKEN`；Gateway 对内部 PushService fail closed。
- Redis 支持 `single` / `sentinel` / `cluster`：设置 `data.redis.mode`、`addrs`、`master_name`；
  开发用 Sentinel 模板见 `deploy/compose/redis-sentinel.yml`。
- 生产环境请设置 `OBSERVABILITY_PPROF_TOKEN` 或 `OBSERVABILITY_PPROF_DISABLED=1`。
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

- [SDK 使用说明](pkg/sdk/README.md)
- [External Bot 协议](docs/bot-protocol.md)
- [External Bot 示例](examples/bot/main.go)

## 许可证

[MIT](LICENSE)
