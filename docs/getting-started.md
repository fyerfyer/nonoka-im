# 快速开始

这篇文档带你从零启动 Nonoka IM，并在浏览器里完成注册、登录和第一条消息。目标是 5 分钟内跑起来；更细的开发流程见 [development.md](development.md)。

## 前置条件

- Docker 与 Docker Compose。
- 如果要本地编译：Go 1.25。
- 如果要本地开发 Web：Node.js 20/22 + pnpm 10。
- 可选：一个 OpenAI-compatible provider key（例如 `DEEPSEEK_API_KEY`），只有运行 Agent 时才需要。

## 一键启动完整栈

```bash
make demo
```

该命令会构建并启动：

- PostgreSQL、Redis、MongoDB、Kafka、OpenFGA。
- `nonoka-im`（HTTP + gRPC + WebSocket Gateway）。
- `msgworker`（消息持久化 / 排序 / 推送）。
- `agent-worker`（Agent run 执行）。
- `bot-worker`（External Bot Webhook 投递）。
- Web 前端。

启动后：

| 服务               | 地址                            |
| ------------------ | ------------------------------- |
| Web 前端           | <http://localhost:3001>         |
| HTTP API           | <http://localhost:8000>         |
| WebSocket          | `ws://localhost:8000/ws`        |
| gRPC               | `localhost:9002`                |
| Prometheus metrics | <http://localhost:8000/metrics> |
| Jaeger UI（demo）  | <http://localhost:16686>        |

首次构建需要访问 Go 模块代理和 npm registry。Dockerfile 默认使用 `goproxy.cn`，可以覆盖：

```bash
docker compose -f docker-compose.yml build --build-arg GOPROXY=https://proxy.golang.org,direct
```

如果宿主端口被占用，可以只改映射端口：

```bash
NONOKA_HTTP_PORT=8001 NONOKA_GRPC_PORT=9003 NONOKA_WEB_PORT=3010 NONOKA_POSTGRES_PORT=55432 \
  docker compose -f docker-compose.yml up -d --build
```

停止并清理：

```bash
make demo-down
```

## 注册、登录、发消息

1. 打开 <http://localhost:3001>。
2. 注册两个账号（或在一个浏览器里注册两个用户名）。
3. 用其中一个账号登录，搜索另一个用户，开始单聊。
4. 发送一条文本消息，确认对方能实时收到。
5. 创建一个群聊，把两个账号拉进去，验证群消息和未读数。

如果浏览器提示 `Failed to fetch` 或 `ERR_CONNECTION_REFUSED`，先确认后端是否监听 `127.0.0.1:8000`；这通常表示服务还没启动，不是账号校验失败。更多排查见 [operations/troubleshooting.md](operations/troubleshooting.md)。

## 配置 Agent（可选）

在仓库根目录的 `.env` 中设置 provider key：

```bash
DEEPSEEK_API_KEY=sk-...
```

然后重启 `nonoka-im` 和 `agent-worker`：

```bash
docker compose -f docker-compose.yml up -d nonoka-im agent-worker
```

没有 key 时 IM 仍可正常使用，Agent run 会在运行时报告模型不可用。模型目录保存 provider、base URL、上游 model key 与环境变量引用（`key_ref`）；provider key 的值只存在于进程环境。Web 的 **Operator Console**（`/admin`）可以创建/编辑/probe 模型、查看配额/用量、审计、MCP 与 Skill。默认 bootstrap 模型为 `deepseek-flash`，可用 `LLM_BOOTSTRAP_*` 覆盖。

平台管理员通过 `AGENT_ADMIN_USER_IDS=<user-id>` 指定。注册用户后重启 `nonoka-im`，启动时会幂等写入 OpenFGA `platform:global#admin`：

```bash
AGENT_ADMIN_USER_IDS=<user-id> docker compose -f docker-compose.yml up -d nonoka-im
```

打开 Web 的 **Agents** 页面创建并发布 Agent，再在私聊或已授权的群聊中触发它。

## 本地开发：只启动基础设施

```bash
# PostgreSQL、Redis、MongoDB、ZooKeeper、Kafka、OpenFGA（可选 Jaeger）
docker compose -f docker-compose.yml up -d \
  postgres redis mongodb zookeeper kafka \
  openfga-postgres openfga-migrate openfga jaeger
```

demo 的 Kafka 允许自动建 topic；手动运行后端时，显式创建消息 topic：

```bash
docker exec nonoka_kafka kafka-topics \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic im-messages \
  --partitions 3 --replication-factor 1
```

`configs/config.local-infra.yaml` 直连上面的 demo 容器端口（PostgreSQL `nonoka/nonoka`、Redis 6380、MongoDB rs0 27017、Kafka 9092），搜索使用 MongoDB fallback，不依赖 Meilisearch。

## 本地构建并启动后端

```bash
make build
```

```bash
# 终端 1：HTTP/gRPC API + WebSocket Gateway
OPENFGA_API_URL=http://127.0.0.1:8080 \
OPENFGA_API_TOKEN=nonoka-openfga-dev-key \
OPENFGA_AUTO_BOOTSTRAP=true \
INTERNAL_PUSH_TOKEN=dev-internal-push-token-0123456789abcdef \
AGENT_SECRET_KEY=dev-agent-secret-key-0123456789abcdef \
./bin/nonoka-im -conf ./configs/config.local-infra.yaml

# 终端 2：消息消费、落库与推送
INTERNAL_PUSH_TOKEN=dev-internal-push-token-0123456789abcdef \
./bin/msgworker -conf ./configs/config.local-infra.yaml
```

`INTERNAL_PUSH_TOKEN` 由 Gateway、MsgWorker 和 AgentWorker 共享；`AGENT_SECRET_KEY` 用于 Gateway 的签名媒体 URL 和 Agent credential 加密，即使只跑 IM 也要配置。Agent / bot worker 使用各自配置：

```bash
OPENFGA_API_URL=http://127.0.0.1:8080 \
OPENFGA_API_TOKEN=nonoka-openfga-dev-key \
OPENFGA_AUTO_BOOTSTRAP=true \
INTERNAL_PUSH_TOKEN=dev-internal-push-token-0123456789abcdef \
AGENT_WORKER_JWT_SECRET=dev-agent-worker-jwt-secret-0123456789abcdef \
AGENT_SECRET_KEY=dev-agent-secret-key-0123456789abcdef \
./bin/agent-worker -conf ./configs/agent-worker.yaml

# bot-worker 优先使用 BOT_SECRET_KEY；未设置时回退到 AGENT_SECRET_KEY。
OPENFGA_API_URL=http://127.0.0.1:8080 \
OPENFGA_API_TOKEN=nonoka-openfga-dev-key \
OPENFGA_AUTO_BOOTSTRAP=true \
BOT_SECRET_KEY=dev-bot-secret-key-0123456789abcdef \
./bin/bot-worker -conf ./configs/bot-worker.yaml
```

生产环境请用 `openssl rand -hex 32` 生成这些值；仓库里的 demo 值和 `change-me` 占位符会被 `NONOKA_ENV=production` 拒绝。

MsgWorker 通过 `server.grpc.addr` 或 `GATEWAY_GRPC_ADDR` 找到 Gateway。OpenFGA 的开发 Compose 会自动创建或复用名为 `nonoka-im` 的 store，并写入仓库内的授权模型。生产环境应关闭 `OPENFGA_AUTO_BOOTSTRAP`，改用部署 Secret 固定 `OPENFGA_STORE_ID` 和 `OPENFGA_MODEL_ID`。

## 启动 Web 前端（本地开发）

`make demo` / `make demo-scale` 已包含 Web 前端容器；以下步骤仅用于本地调试：

```bash
cd web/app
pnpm install
NEXT_PUBLIC_API_BASE_URL=http://127.0.0.1:8000 pnpm dev
```

本地 `pnpm dev` 使用 Next.js 默认的 3000 端口；`make demo` 的 Web 容器映射在 3001。如需固定到 3001：

```bash
pnpm dev -- -p 3001
```

前端开发详情见 [web/app/README.md](../web/app/README.md)。

## 运行 SDK 示例

```bash
cd examples/chatapp
go run ./cmd/client
```

示例默认连接 `make demo` 的 `:8000`；如果连接 `make demo-scale` 的 nginx（`:18000`），用 `CHAT_BASE_URL`、`CHAT_HTTP_ADDR` 和 `CHAT_GATEWAY_WS` 覆盖。更多 SDK 用法见 [pkg/sdk/README.md](../pkg/sdk/README.md)。

## 下一步

- 想理解内部结构：读 [architecture.md](architecture.md)。
- 想参与开发：读 [development.md](development.md)。
- 想部署/扩容：读 [operations/deployment.md](operations/deployment.md) 和 [operations/capacity.md](operations/capacity.md)。
- 想接 API / SDK：读 [reference/http-api.md](reference/http-api.md) 和 [reference/websocket.md](reference/websocket.md)。
