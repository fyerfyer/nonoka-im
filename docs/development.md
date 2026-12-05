# 本地开发

这篇文档面向要修改代码的贡献者。只想先跑起来，读 [getting-started.md](getting-started.md) 就够了。

## 前置条件

- Go 1.25。
- Docker 与 Docker Compose。
- Node.js 20/22 + pnpm 10（只在开发 Web 前端时需要）。
- Protocol Buffers 工具链和 `wire`：只改 proto / DI 时需要；首次运行 `make init` 安装 pinned 工具。

Secrets 放在仓库根目录 `.env`，它已被 git 忽略。不要把 API key、token 或生成的凭据提交到仓库。

## 第一次初始化

```bash
make init       # 安装 protoc 插件 / kratos / wire
make test-deps-up
```

`make test-deps-up` 会启动测试用的 PostgreSQL、Redis、MongoDB、Kafka、Meilisearch 和 OpenFGA，端口见 `docker-compose.test.yml`。

## 启动完整 demo

```bash
make demo
```

前端在 <http://localhost:3001>，后端在 <http://localhost:8000>。停止：

```bash
make demo-down
```

多网关和压测栈：

```bash
make demo-scale     # nginx :18000，2 gateway，N msgworker
make demo-perf      # lean perf stack：不启动 web/agent/bot/search/jaeger
make demo-cluster   # Redis Cluster benchmark
```

这些栈共享端口，切换前先 `make demo-down`。

## 只启动基础设施并本地运行进程

```bash
docker compose -f docker-compose.yml up -d \
  postgres redis mongodb zookeeper kafka \
  openfga-postgres openfga-migrate openfga jaeger

docker exec nonoka_kafka kafka-topics \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic im-messages \
  --partitions 3 --replication-factor 1

make build
```

```bash
# 终端 1
OPENFGA_API_URL=http://127.0.0.1:8080 \
OPENFGA_API_TOKEN=nonoka-openfga-dev-key \
OPENFGA_AUTO_BOOTSTRAP=true \
INTERNAL_PUSH_TOKEN=dev-internal-push-token-0123456789abcdef \
AGENT_SECRET_KEY=dev-agent-secret-key-0123456789abcdef \
./bin/nonoka-im -conf ./configs/config.local-infra.yaml

# 终端 2
INTERNAL_PUSH_TOKEN=dev-internal-push-token-0123456789abcdef \
./bin/msgworker -conf ./configs/config.local-infra.yaml

# 可选：Agent / Bot worker
OPENFGA_API_URL=http://127.0.0.1:8080 \
OPENFGA_API_TOKEN=nonoka-openfga-dev-key \
OPENFGA_AUTO_BOOTSTRAP=true \
INTERNAL_PUSH_TOKEN=dev-internal-push-token-0123456789abcdef \
AGENT_WORKER_JWT_SECRET=dev-agent-worker-jwt-secret-0123456789abcdef \
AGENT_SECRET_KEY=dev-agent-secret-key-0123456789abcdef \
./bin/agent-worker -conf ./configs/agent-worker.yaml

# bot-worker 优先读取 BOT_SECRET_KEY，未设置时回退到 AGENT_SECRET_KEY。
OPENFGA_API_URL=http://127.0.0.1:8080 \
OPENFGA_API_TOKEN=nonoka-openfga-dev-key \
OPENFGA_AUTO_BOOTSTRAP=true \
BOT_SECRET_KEY=dev-bot-secret-key-0123456789abcdef \
./bin/bot-worker -conf ./configs/bot-worker.yaml
```

Gateway 即使只启用 IM、不启动 Agent worker，也要配置 `AGENT_SECRET_KEY`（签名媒体 URL / Agent credential 加密）和 `INTERNAL_PUSH_TOKEN`（内部 PushService 认证）。生产环境用 `openssl rand -hex 32` 生成，不要复用 demo 值。

`configs/config.local-infra.yaml` 直连 demo 容器端口；`configs/config.docker.yaml` 用于容器内。完整配置说明见 [reference/configuration.md](reference/configuration.md)。

## 前端开发

```bash
cd web/app
pnpm install
NEXT_PUBLIC_API_BASE_URL=http://127.0.0.1:8000 pnpm dev
```

Next.js 16 与训练数据中的旧版本有破坏性差异。改前端前先读 [web/app/AGENTS.md](../web/app/AGENTS.md) 和 `node_modules/next/dist/docs/` 里对应的指南。

常用检查：

```bash
pnpm lint
pnpm exec tsc --noEmit
pnpm build
pnpm format
```

## 生成代码

改 `api/**/*.proto` 或 `internal/**/*.proto` 后：

```bash
make api       # 生成 API 的 pb.go / http / grpc / openapi
make config    # 生成内部配置 pb.go
make generate  # 执行 go generate + go mod tidy
make all       # 执行以上全部
```

前端消费的 proto 变更还要在 `web/app` 运行：

```bash
pnpm proto:gen
git diff -- lib/proto/im.js lib/proto/im.d.ts
```

CI 会校验 Wire 和前端 proto 生成物没有漂移；`openapi.yaml` 由 `make api` 生成，提交前 review diff。不要手改生成的 `openapi.yaml`。

## Wire 依赖注入

改了 `cmd/nonoka-im/wire.go` 的 provider 后：

```bash
make generate
make check-wire   # 重新生成并检查 git diff
```

或者手动：

```bash
cd cmd/nonoka-im
go run github.com/google/wire/cmd/wire@latest
```

## 测试

### 全量门禁

```bash
make test
```

它会：

1. 启动真实测试依赖（PostgreSQL、Redis、MongoDB、Kafka、Meilisearch、OpenFGA）。
2. 跑 architecture / unit / race。
3. 跑 `test/integration` 和 `test/loadtest`。
4. 清理依赖。

### 分组测试

```bash
make test-deps-up
make test-arch
make test-auth
make test-gateway
make test-gateway-concurrent
make test-kafka
make test-bots
make test-sdk
make test-release-gate
make test-deps-down
```

### 真实模型测试（opt-in）

默认测试不调用真实模型，使用 fake runtime 覆盖 Agent 编排。真实 LLM 测试需要：

```bash
NONOKA_AGENT_LIVE=1 go test ./test/agentlive/... -count=1
```

并从仓库根目录 `.env` 读取 `DEEPSEEK_API_KEY`。真实公网 MCP 测试用 `NONOKA_MCP_LIVE=1`。不要把 key 写进代码或提交 `.env`。

### 提交前检查

```bash
gofmt -w $(git ls-files '*.go')
go vet ./...
make test-arch
make check-wire
make docs-check
```

如果改了前端：

```bash
cd web/app
pnpm lint
pnpm exec tsc --noEmit
pnpm build
```

## 调试

- 看容器日志：`docker compose -f docker-compose.yml logs -f nonoka-im msgworker agent-worker bot-worker`。
- 看健康检查：`curl -fsS http://127.0.0.1:8000/healthz`。
- 看 metrics：<http://localhost:8000/metrics>。
- 看链路：demo 的 Jaeger UI <http://localhost:16686>。
- 常见问题：见 [operations/troubleshooting.md](operations/troubleshooting.md)。

## 目录边界和新增代码落点

开始写代码前读 [architecture.md](architecture.md) 和 [AGENTS.md](../AGENTS.md)。最重要的规则：

- `internal/service` 只做 transport 适配，不 import `internal/data/*` 或 `internal/im/storage`。
- 业务规则放 `internal/biz`、`internal/im/app`、`internal/agent/app`、`internal/bot/app`。
- `internal/data` 只实现 repository，不 import `service`/`api`。
- 新 Agent 工具放 `internal/agent/tools/{catalog,builtin}`，不要在 `eino` 里写 `switch toolName`。
- Kafka job 由 `internal/<domain>/{app,consumer,worker}` 组成，`cmd/*` 只做装配。

## 分支和提交

- 分支：`feat/<topic>`、`fix/<topic>`、`refactor/<topic>`、`test/<topic>`、`chore/<topic>`；不要带 `p0` / `phase1` 之类阶段标签。
- 提交信息尽量使用 conventional commits：`feat:`、`fix:`、`docs:`、`test:`、`refactor:`、`chore:`。
- PR 描述包含问题、方案、验证命令；UI 改动附截图或录屏；行为/配置/API 变化同时更新文档。

## 文档维护

- 当前文档在 `docs/`，历史文档在 `docs/archive/`；索引在 [docs/README.md](README.md)。
- Markdown 一段一行，不要按固定列宽手动换行。
- 提交前运行 `make docs-format` 和 `make docs-check`。
- 新增 benchmark 报告放 `docs/benchmarks/reports/`，不要改旧报告的数字。
