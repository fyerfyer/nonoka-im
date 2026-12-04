# 发布检查清单

这是 tagged release 的手工清单。CI 会验证格式、Wire drift、Docker build、测试和前端 build，但发布镜像和 Git tag 是 maintainer 动作；仓库不提供脆弱的自动发布 workflow。

## 1. 冻结与 changelog

- [ ] `CHANGELOG.md` 的 `Unreleased` 覆盖所有用户可见变化、安全修复、配置变化和迁移。
- [ ] 把 `Unreleased` 条目移到 `## [x.y.z] - YYYY-MM-DD`，保留新的空 `Unreleased`。
- [ ] `SECURITY.md` 的支持版本说明仍然匹配 release line。
- [ ] 文档索引 `docs/README.md` 已更新；没有 orphan 文档。

## 2. 生成代码与配置

```bash
gofmt -l $(git ls-files '*.go')        # 必须无输出
make check-wire                        # cmd/nonoka-im/wire_gen.go 必须干净
make compose-config                    # 所有 wrapper + standalone topology
make docs-check                        # Markdown 格式 + 相对链接
```

- [ ] 改过 `api/**/*.proto`：运行 `make api` 并提交生成文件。
- [ ] 改过 `internal/**/*.proto`：运行 `make config`。
- [ ] Web 消费的 API 变化：在 `web/app` 运行 `pnpm proto:gen`，review `lib/proto/` diff。前端 CI 会重新生成并检查这个漂移。
- [ ] 不要手改生成的 `openapi.yaml`；手写路由记录在 [../reference/http-api.md](../reference/http-api.md)。

## 3. 测试与构建

```bash
go vet ./...
make test-arch
make test                              # 真实基础设施集成套件
make test-release-gate                 # claim/sweeper/outbox/shutdown/search
make test-sdk-import
docker build -t nonoka-im:<version> .
```

- [ ] 前端：`pnpm install --frozen-lockfile`、`pnpm lint`、`pnpm exec tsc --noEmit`、`pnpm build` in `web/app`。
- [ ] 用 `NONOKA_ENV=production` + 故意弱 secret 验证 fail-closed；启动必须在服务流量前失败。
- [ ] 用单文件 `/data/conf/config.yaml` 和可达的 PostgreSQL/Redis/MongoDB/Kafka/OpenFGA 做镜像 smoke。
- [ ] 如果改了 demo/quickstart 命令，实际跑一遍 [getting-started.md](../getting-started.md)。

## 4. 安全审查

```bash
# 可选，依赖网络；不在默认 CI gate 里。
make vulncheck
```

- [ ] `make vulncheck` 没有可达漏洞，或每个 finding 都有缓解/升级计划。
- [ ] 仓库和镜像层没有 `.env`、provider key、token、私钥或客户数据。
- [ ] 生产设置强 `AGENT_WORKER_JWT_SECRET`、`AGENT_SECRET_KEY`、`BOT_SECRET_KEY`、`INTERNAL_PUSH_TOKEN`、`OPENFGA_API_TOKEN` 和 media/JWT secret；固定 OpenFGA store/model，关闭 auto-bootstrap。
- [ ] `gateway.allowed_origins` 非空；pprof 受保护或关闭；`/metrics` 按需保护。

## 5. Tag 与发布

- [ ] `git tag -s vX.Y.Z -m "vX.Y.Z"` 并 push tag。
- [ ] 从 tagged commit 构建并推送镜像：

```bash
docker build -t ghcr.io/<owner>/nonoka-im:vX.Y.Z .
docker push ghcr.io/<owner>/nonoka-im:vX.Y.Z
```

- [ ] 用 changelog section 写 release notes，附镜像 digest。
- [ ] 发布后：开新的 `Unreleased`；把新 benchmark 加到 [../benchmarks/README.md](../benchmarks/README.md)；验证从 tagged tree 跑 `make demo` / `make demo-scale`。

## 6. 回滚

- 应用回滚：部署上一个 tag 的镜像；数据库迁移 forward-only，不要回滚已发布 migration。
- 配置回滚：恢复上一版 YAML/secret；注意 `NONOKA_ENV=production` 的 fail-closed 行为。
- Agent 调度回滚：`disable_fair_scheduler: true` 退回旧 FIFO，仅用于诊断/短期回滚。
- Kafka/MongoDB 回滚：按各自 lab 指南执行，不要在无备份的情况下重建 volume。
