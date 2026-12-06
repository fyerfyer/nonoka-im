# 部署 Profile 矩阵

> Status: current。本文说明 Helm chart 的组件 profile、每个 profile 的依赖和 Secret、IM-only 仍然存在的 API，以及 SDK 在各 profile 下的可用范围。Kubernetes 操作细节见 [kubernetes.md](kubernetes.md)，整体数据/投递保证见 [../design/guarantees-and-limits.md](../design/guarantees-and-limits.md)。

## 1. 先理解 profile 的边界

Profile 只决定**启动哪些应用 workload**，不决定依赖是否高可用，也不裁剪 gateway 的 API。所有 profile 都使用同一个 `cmd/nonoka-im` 镜像和同一个 gateway 二进制；该二进制在启动时总是构造 IM、Agent、Bot 和 OpenFGA 相关服务。因此 IM-only 仍然需要 PostgreSQL、MongoDB、Redis、Kafka、OpenFGA 和 Agent/Bot 凭据 sealing key，只是不启动 `agent-worker`/`bot-worker` 去消费和执行。

HA profile 也不安装依赖。chart 只管理 gateway、msgworker、agent-worker、bot-worker 和迁移 Job；PostgreSQL、Redis、MongoDB、Kafka、OpenFGA 由外部提供。`values-ha.yaml` 的多副本、PDB、HPA、拓扑分布和 NetworkPolicy 只证明应用层行为，不是依赖侧 HA。

## 2. 组件 profile 矩阵

| Profile | 组成 | 默认形态 | 适用场景 | 关键限制 |
| --- | --- | --- | --- | --- |
| `values.yaml` / `values-im.yaml` | gateway + msgworker | 单副本、HPA/PDB/NetworkPolicy/Ingress 关闭 | 本地/单节点 IM-only 功能部署 | 仍暴露 Agent/Bot API，仍需要 OpenFGA 和 `AGENT_SECRET_KEY`；没有 Agent/Bot worker。 |
| `values-im-ha.yaml` | gateway + msgworker | standalone HA：2 gateway / 3 msgworker；PDB、HPA、topology spread、NetworkPolicy、Ingress | IM-only 的应用层 HA 参考 | 直接 `-f` 使用；仍暴露 Agent/Bot API，仍需要 OpenFGA 和 `AGENT_SECRET_KEY`，不提供依赖 HA。 |
| `values-im-bot.yaml` | gateway + msgworker + bot-worker | 单副本 | 外部 Bot 接入，不运行 AI Agent | 需要 `agent-events` 和 `BOT_SECRET_KEY`；Agent API 仍存在但 run 不执行。 |
| `values-im-bot-ha.yaml` | gateway + msgworker + bot-worker | standalone HA：2/3/2；PDB/HPA/拓扑/NetworkPolicy/Ingress | 外部 Bot 的应用层 HA 参考 | 直接 `-f` 使用；需要 `agent-events` 和 `BOT_SECRET_KEY`；Bot Webhook 接收方仍需按 `webhook-id` 去重。 |
| `values-full.yaml` | gateway + msgworker + agent-worker + bot-worker | 单副本 | 完整 IM + Agent + Bot 功能部署 | 需要 provider key；单副本不具备应用层 HA。 |
| `values-ha.yaml` | 全部四个 workload | full HA：2/3/2/2；PDB/HPA/拓扑/NetworkPolicy/Ingress；默认 Traefik | 完整平台的应用层 HA 参考 | 依赖、TLS、provider key 和 OpenFGA store/model 需自行提供；仍是生产起点，不是 SLA。 |
| `values-ha-nginx.yaml` | 叠加在任一 HA profile 上 | 把 Ingress 换成 ingress-nginx 兼容配置 | 必须继续使用 nginx 的存量环境 | legacy ingress overlay，不是默认路径；ingress-nginx 已 EOL。 |
| `values-ha-lab.yaml` | 全部四个 workload | 多节点 kind；Traefik、PDB/HPA/NetworkPolicy、fake runtime | 1 control-plane + 3 worker 的 HA 行为演练 | 单 Docker host、emptyDir 依赖、明文连接、fake Agent；不能当生产容量或 multi-AZ 证据。 |
| `values-kind.yaml` | 全部四个 workload | 单节点 kind；NodePort 30080 → 宿主 18000、fake runtime | 单节点快速 smoke 和单 Pod 故障注入 | kindnet 不执行 NetworkPolicy；emptyDir 重建丢数据；不是 HA。 |

HA profile 直接使用各自的 values 文件，不需要再叠加 `values-ha.yaml`：

```bash
# IM-only HA
helm upgrade --install nonoka deploy/helm/nonoka-im -n nonoka \
  -f deploy/helm/nonoka-im/values-im-ha.yaml \
  --set existingSecret=nonoka-im-secrets

# IM + Bot HA
helm upgrade --install nonoka deploy/helm/nonoka-im -n nonoka \
  -f deploy/helm/nonoka-im/values-im-bot-ha.yaml \
  --set existingSecret=nonoka-im-secrets
```

`values-ha.yaml`、`values-im-ha.yaml` 和 `values-im-bot-ha.yaml` 默认使用 Traefik；如果存量环境必须使用 ingress-nginx，再在这些 HA profile 上叠加 `values-ha-nginx.yaml`。ingress-nginx 已 EOL，新部署不要把它当默认路径。

## 3. 依赖矩阵

| 依赖 | 所有 profile 都需要 | 权威数据/用途 | HA 注意 |
| --- | --- | --- | --- |
| PostgreSQL | 是 | users/auth、conversations、groups、agent runs/approvals/usage、audit、bot registry/deliveries、迁移 | 托管服务或 operator；PITR/备份；连接预算覆盖所有进程 pool；不要让迁移走 transaction-mode PgBouncer。 |
| MongoDB | 是 | messages、inboxes、mention_inboxes、topic_seqs、IM files、search/agent outbox | 生产用 replica set；明确 write concern；单节点 lab 的 emptyDir 不是数据库。 |
| Kafka | 是 | `im-messages`、`agent-events` 及 DLQ/parked topic | 生产至少 3 broker、RF=3、`min.insync.replicas=2`；lab 单 broker/RF=1。 |
| Redis | 是 | session/routing、heartbeat、Snowflake node lease、push retry、run replay、限流 | 生产用 noeviction 风格；Redis 丢失要求重新认证，并可能丢 retry/replay。 |
| OpenFGA | 是 | 群成员、Agent 分享、平台管理员等授权关系 | 固定 store/model，生产关闭 auto bootstrap；使用持久 datastore 和 API token。 |
| Meilisearch | 否 | 可选搜索索引；默认 Mongo fallback | 派生数据，可用 `cmd/search-index` 重建。 |
| LLM provider | 否 | 真实 Agent run 和 model probe | key 只放 Secret/环境变量；IM-only 不执行模型，但配置/探测模型时仍需要对应 key。 |

依赖端点和凭据优先放在 `existingSecret`；`data.*` values 只是 lab 便利方式，写入 values 的内容会进入 Helm release，不应视为机密。

[`deploy/observability/alerts.yml`](../../deploy/observability/alerts.yml) 是独立的 Prometheus 规则文件，chart 不安装 Prometheus 或这些规则；由监控栈自行加载。`scripts/msgworker-recover.sh`（`make msgworker-recover`）需要 `kubectl` 能访问目标 namespace 的 Deployment/Pod，默认 dry-run，且只做 rollout restart，不修改 Kafka offset 或依赖状态。

## 4. Required Secret

`existingSecret` 的 key 是应用环境变量名；chart 不创建 Secret。所有 profile 至少需要：

| Key | 用途 |
| --- | --- |
| `AUTH_JWT_SECRET` | 用户 access/refresh token 签名，32+ 字节。 |
| `INTERNAL_PUSH_TOKEN` | gateway 内部 PushService 认证，所有进程共享。 |
| `AGENT_WORKER_JWT_SECRET` | Agent/Bot 发送 token 签名，gateway 与 worker 一致。 |
| `AGENT_SECRET_KEY` | Agent 凭据加密材料；gateway 在 IM-only 下也会构造相关服务。 |
| `OPENFGA_API_TOKEN` | OpenFGA preshared key；无 auth 的 lab 可省略。 |
| `POSTGRES_DSN` | 迁移和所有应用。 |
| `MONGODB_URI` | 消息和 outbox。 |
| `REDIS_ADDR` / `REDIS_ADDRS` / `REDIS_PASSWORD` / `REDIS_USERNAME` | session/routing/lease。 |
| `KAFKA_BROKERS` | IM 和 agent topic。 |

按 profile 追加：

- IM + Bot / Full：`BOT_SECRET_KEY`。未设置时 bot-worker 回退到 `AGENT_SECRET_KEY`；生产建议独立，避免 bot token sealing 和 Agent 凭据共用密钥。
- Full / 真实 Agent：provider key（例如 `DEEPSEEK_API_KEY`），对应 `model_catalog.key_ref`。
- HA Ingress：TLS Secret（`gateway.ingress.tls`）。
- 可选：`MEDIA_URL_SECRET`（未设置回退 `AGENT_SECRET_KEY`）、`OBSERVABILITY_PPROF_TOKEN`、`OBSERVABILITY_METRICS_TOKEN`。

**为什么 IM-only 仍要 Agent/Bot key：** gateway 的 wire 图无条件构造 Agent 和 Bot 管理/运行时服务；`provideBotService` 在启动时调用 `botadapters.NewSealer()`，缺少 `BOT_SECRET_KEY` 和 `AGENT_SECRET_KEY` 会直接启动失败。关闭 worker 并不会移除这些 HTTP/gRPC handler，也不会跳过依赖初始化。

## 5. agent-events topic 要求

`data.kafka.agentEventsTopic`（默认 `agent-events`）是唯一 topic 名来源，`agentWorker.kafka.topic` 和 `botWorker.events.topic` 必须留空或与它一致。msgworker 始终启用 Agent trigger outbox，即使没有 agent-worker/bot-worker，也可能因 P2P bot、群 mention 或外部 Bot 配置而发布事件。

因此：

- IM-only 和 IM+Bot 也必须预先创建 `agent-events` 和 `agent-events-dlq`，或确认 broker 允许自动建 topic；否则 outbox 会积压、发布失败并持续重试。
- chart 的 `agentWorker.kafka.ensureTopics` 只在 agent-worker 启用时负责建 topic；IM-only 关闭 agent-worker 后不要依赖它。
- Full 和 HA lab 可以让 agent-worker 建 topic；生产仍建议由平台预创建，明确 partition 数、RF 和 DLQ 保留期。
- `agent-events` 的分区数限制 agent-worker/bot-worker consumer group 的并行度；worker 副本数超过分区数只会空转。bot-worker 和 agent-worker 使用不同 consumer group，消费同一个 topic。

## 6. IM-only 下仍然存在的 API

IM-only 只关闭 worker，不关闭 gateway handler。以下 HTTP/gRPC API 仍然注册并可调用：

- IM：auth、dispatch、message、user、conversation、group、file、内部 PushService、WebSocket `/ws`。
- Agent：Agent 配置/版本/分享、run 创建/查询/取消/重试/审批、registry（models/MCP/Skills）、quota、audit、outbox admin。
- Bot：Bot 管理、token、Webhook 配置、投递日志、runtime `/v1/bot/*`。
- 运维：`/healthz`、`/readyz`、`/metrics`、`/v1/admin/gateways`。

行为差异：

- 没有 agent-worker 时，Agent run 可以入队但不会被 claim/执行；查询会看到 queued，terminal 事件不会产生。
- 没有 bot-worker 时，Bot 管理 API 和 runtime 写消息仍可用，但 mention/DM 的 Webhook 投递不会被 worker 发出。
- 模型目录、key_ref、quota 和审计仍由 gateway 管理；Agent run 的真实模型调用只发生在 agent-worker，model probe 仍可能由 gateway 直接发起。
- 因此不要用“API 404”判断组件是否启用；看 `kubectl get deploy` 和 worker 指标。

## 7. SDK 支持范围

`pkg/sdk` 是 human/Agent 客户端：

- IM 能力（Auth、Users、Conversations、Messages、Groups、Files、Realtime）在所有 profile 下都应可用，取决于 gateway 和依赖是否健康。
- `Agents`、`Models`、`Quotas`、`Audit`、`MCP`、`Skills`、`Runs` 的 HTTP 调用在 IM-only 下仍可编译和请求；run 是否执行取决于 agent-worker。
- `RunStream` 依赖 gateway 的 run event 通道和 Redis replay；IM-only 可以连接但没有 worker 产生新事件。
- Realtime 的 `gatewayUrl`/`gatewayUrls` 轮换和 gap sync 在所有 profile 下一致。

`pkg/botsdk` 是 External Bot 客户端：

- 管理 API 由 gateway 提供；token、Webhook、投递日志在所有 profile 下可管理。
- Webhook 的实际投递需要 bot-worker；IM-only 不会投递，IM+Bot/Full 才会。
- 接收方仍必须按 `webhook-id` 幂等处理。

## 8. 选择建议

- 只想学 IM 主链路：`values-im.yaml` + 单节点依赖；先接受“没有 Agent/Bot worker”的行为差异。
- 只想接外部 Bot：`values-im-bot.yaml`，并预建 `agent-events`/DLQ。
- 想体验完整 Agent：`values-full.yaml` + provider key；先用 fake runtime 或小配额验证。
- 想做应用层 HA 演练：`values-ha-lab.yaml` + `make k8s-up`；结果只写 lab 证据。
- 想上线：从 `values-ha.yaml` 出发，替换 Ingress/TLS/OpenFGA/依赖和 Secret，并阅读 [guarantees-and-limits.md](../design/guarantees-and-limits.md) 的非目标。不要把 kind 或 Compose 的结果写成生产 SLA。
