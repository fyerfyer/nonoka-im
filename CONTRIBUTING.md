# 贡献指南

感谢你愿意贡献。这个仓库是 Go IM 系统 + Next.js Web 客户端 + Go SDK；请保持改动小而可测，并遵守 [`AGENTS.md`](AGENTS.md) 的架构规则。

提交即表示你同意贡献按项目的 [MIT License](LICENSE) 授权，并遵守 [Code of Conduct](CODE_OF_CONDUCT.md)。

## 前置条件

- Go 1.25。
- Docker + Compose（集成测试使用真实 PostgreSQL、Redis、MongoDB、Kafka、OpenFGA）。
- Node.js 20/22 + pnpm 10（`web/app`）。
- 只有改 proto / DI 时才需要 Protocol Buffers 工具和 `wire`；先运行一次 `make init`。

Secrets 放在仓库根目录 `.env`（已被 git 忽略）。不要把 API key、token 或生成的凭据提交到仓库。

## 工作流

1. Fork 仓库并创建 topic 分支：`feat/<topic>`、`fix/<topic>`、`refactor/<topic>`、`test/<topic>` 或 `chore/<topic>`。不要用阶段标签（`p0` / `phase1`）。
2. 改代码并补测试。功能改动必须在 `docker-compose.test.yml` 的真实基础设施上跑过，不能只用 mock。
3. 开 PR 前跑相关检查。

```bash
gofmt -w $(git ls-files '*.go')
go vet ./...
make test-arch
make check-wire           # 验证 cmd/nonoka-im/wire_gen.go 是最新的
make docs-check           # Markdown 格式 + 相对链接
make test                 # 起依赖，跑完整套件，清理

cd web/app
pnpm install --frozen-lockfile
pnpm lint
pnpm exec tsc --noEmit
pnpm build
```

如果只需要一个集成测试分组，先 `make test-deps-up`，再运行 `make test-auth`、`make test-gateway`、`make test-gateway-concurrent`、`make test-kafka`、`make test-bots`、`make test-sdk` 或 `make test-release-gate`。Agent live 测试从仓库根 `.env` 读取 `DEEPSEEK_API_KEY`；不要把 key 写进代码或提交 `.env`。

## 生成代码与 schema

- 改 `api/**/*.proto`，运行 `make api`。
- 改 `internal/**/*.proto` 配置 schema，运行 `make config`。
- 改 Wire provider，运行 `make generate`（或 `make all`）；`make check-wire` 必须让 `cmd/nonoka-im/wire_gen.go` 无 diff。
- Web 消费的 API 变化，在 `web/app` 运行 `pnpm proto:gen`，review `lib/proto/` diff。前端 CI 会重新生成并检查这个漂移。
- 数据库迁移在 `internal/data/migrations`；保持 forward-only，不要改已发布的 migration。
- 可选漏洞扫描：`make vulncheck`（依赖网络，不在默认 CI gate 里）。

## 架构边界

短版（完整规则见 [`AGENTS.md`](AGENTS.md) 和 [`docs/architecture.md`](docs/architecture.md)）：

- `internal/service` 只做 transport 适配；不能 import `internal/data/*` 或 `internal/im/storage`。
- 业务规则放 `internal/biz`、`internal/im/app`、`internal/agent/app`、`internal/bot/app`。
- `internal/data` 实现 repository；不要 import `service` 或 `api`。
- 新 Agent 工具放 `internal/agent/tools/catalog` + `internal/agent/tools/builtin`；不要写第二个 agent loop。
- Kafka job 由 `internal/<domain>/{app,consumer,worker}` 组成；`cmd/*` 只装配配置、依赖和 lifecycle。

## Pull Request

好的 PR 包含：

- 清晰的问题描述和方案；
- 覆盖改动的测试，以及你跑过的命令；
- UI 改动的截图或短录屏；
- 行为、配置、部署或公共 API 变化时的文档更新；
- 没有无关格式化或生成文件 churn。

提交信息尽量使用 conventional commits：`feat:`、`fix:`、`docs:`、`test:`、`refactor:`、`chore:`。CI 跑 `gofmt`、`go vet`、Wire drift、Docker build、真实依赖的 Go 测试、TypeScript 检查、`pnpm lint` 和 production web build。Maintainer 按 [`docs/operations/release.md`](docs/operations/release.md) 发布。

## 文档

- 当前文档在 `docs/`，历史文档在 `docs/archive/`；总入口是 [`docs/README.md`](docs/README.md)。
- 当前文档以中文为主；代码、命令、API 字段、指标名保留英文。
- Markdown 段落一段一行，不要按固定列宽手动换行；提交前运行 `make docs-format`。
- 行为、配置、部署或公共 API 变化时，在同一个 PR 更新对应文档。
- 新 benchmark 报告放 `docs/benchmarks/reports/`，不要改旧报告数字。
- 旧文档不要直接删除；移到 `docs/archive/` 并加 banner，更新 `docs/README.md` 的旧路径映射。

## 报告安全问题

不要开 public issue。按 [`SECURITY.md`](SECURITY.md) 私下报告。
