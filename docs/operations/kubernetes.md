# Kubernetes 与 HA lab

本文描述 nonoka-im 的 Kubernetes/Helm 部署、multi-node kind HA lab、gateway/msgworker/agent fault drill、PDB/drain/rollout/HPA/Ingress/NetworkPolicy/topology drill 和常用 runbook。目标是验证“应用层 HA”：多 gateway 连接排空、msgworker 扩缩容、Kafka consumer group 恢复、Agent lease/sweeper、迁移顺序和探针语义。

本文也保留单节点快速 lab；单节点结果只用于功能 smoke 和单 Pod 故障注入，不代表生产 HA 或容量。

本文**不**把 Kubernetes 变成生产平台方案。chart 只管理 nonoka-im 应用进程；PostgreSQL、Redis、MongoDB、Kafka、OpenFGA 由外部提供。kind lab 使用单节点、emptyDir、明文连接，只是开发/实验环境，不是高可用或持久化方案。

## 1. Chart 结构

chart 位于 `deploy/helm/nonoka-im/`，默认、组件、HA 和 lab 场景使用 `values*.yaml`；`values-im-ha.yaml` / `values-im-bot-ha.yaml` 是 standalone HA profile，`values-ha-nginx.yaml` 是给存量 ingress-nginx 环境的 legacy ingress overlay。chart 不包含任何数据库或消息队列的 StatefulSet/Deployment；依赖端点通过 values 或 `existingSecret` 注入。

| 文件 | 作用 |
| --- | --- |
| `Chart.yaml` | chart 元数据和 `appVersion`（未设置 `image.tag` 时作为镜像 tag）。 |
| `values.yaml` | 安全默认值：IM-only（gateway + msgworker）；Agent/Bot worker 默认关闭；HPA、PDB、NetworkPolicy、Ingress 默认关闭。 |
| `values-im.yaml` / `values-im-bot.yaml` / `values-full.yaml` | 显式组件 profile：IM-only、IM + 外部 Bot、完整 Agent 平台。 |
| `values-im-ha.yaml` / `values-im-bot-ha.yaml` | standalone HA profile：分别启用 gateway+msgworker 或 gateway+msgworker+bot-worker，保留多副本/PDB/HPA/拓扑/NetworkPolicy/Ingress。 |
| `values-ha.yaml` | 完整 HA 参考：四个 workload 多副本、PDB/HPA/拓扑分布/NetworkPolicy，默认 Traefik。 |
| `values-ha-nginx.yaml` | legacy ingress overlay：在存量环境需要 ingress-nginx 时叠加到任一 HA profile（`values-ha.yaml` / `values-im-ha.yaml` / `values-im-bot-ha.yaml`）。 |
| `values-ha-lab.yaml` | 多节点 kind lab：默认 Traefik、PDB/HPA、NetworkPolicy、fake Agent runtime 和快速 drill 参数。 |
| `values-kind.yaml` | 单节点 kind 快速 lab：四个 workload、NodePort 30080（映射宿主 18000）、低资源、自动建 topic 和 lab 镜像 tag 等。 |
| `files/{gateway,msgworker,agent-worker,bot-worker}.yaml` | 基础 YAML 配置，渲染进 ConfigMap；`config.<component>` 做深度覆盖。 |
| `templates/` | Deployment、Service、ConfigMap、迁移 Job、PDB、HPA、ServiceMonitor 等资源。 |

组件组合、依赖/Secret、`agent-events` 要求和 IM-only API 范围见 [deployment-matrix.md](deployment-matrix.md)。

主要 values：

| Value | 说明 |
| --- | --- |
| `existingSecret` | 已存在的 Secret 名称；chart 不创建 Secret，所有 workload 和迁移 Job 都通过 `envFrom` 消费。 |
| `image.repository` / `image.tag` / `image.pullPolicy` | 五个二进制共用同一个镜像。 |
| `nonokaEnv` | 映射为 `NONOKA_ENV`；生产默认 `production`，会拒绝 demo/弱 secret。 |
| `openfga.apiUrl` / `openfga.storeId` / `openfga.modelId` / `openfga.autoBootstrap` | OpenFGA 端点和固定 store/model；生产关闭 auto bootstrap。 |
| `data.postgres.dsn` / `data.mongodb.uri` / `data.redis.*` / `data.kafka.*` | 非 secret 端点；空值时可以改由 `existingSecret` 的 envFrom 提供。 |
| `gateway.enabled` / `msgworker.enabled` / `agentWorker.enabled` / `botWorker.enabled` | 组件开关；`msgworker` 依赖 `gateway`，`agentWorker`/`botWorker` 依赖 `msgworker`。 |
| `global.nodeSelector` / `global.tolerations` / `global.affinity` / `global.topologySpreadConstraints` | 全局调度默认值；组件级配置覆盖。 |
| `gateway.replicas` / `msgworker.replicas` / `agentWorker.replicas` / `botWorker.replicas` | 各 workload 副本数；HPA 开启时 Deployment 以 `hpa.minReplicas` 为下限。 |
| `gateway.publicUrl` | 客户端拿到的公共 WebSocket URL，例如 `wss://im.example.com/ws`。 |
| `gateway.service.type` / `gateway.service.port` / `gateway.service.nodePort` | 公共 HTTP/WS Service；kind 使用 `NodePort` 30080，再通过 `extraPortMappings` 暴露为宿主 18000。 |
| `gateway.grpcService.enabled` | 创建 headless `gateway-grpc` Service，供 msgworker/agent-worker 按 pod 发现。 |
| `gateway.ingress.*` | Ingress 开关、class、annotations、hosts、TLS。 |
| `gateway.terminationGracePeriodSeconds` / `gateway.preStopSleepSeconds` | gateway 排空窗口。 |
| `gateway.probes.*` / `msgworker.probes.*` / `agentWorker.probes.*` / `botWorker.probes.*` | startup/liveness/readiness 路径和阈值。 |
| `gateway.pdb.*` / `msgworker.pdb.*` / `agentWorker.pdb.*` / `botWorker.pdb.*` | PDB；只有副本数大于 1 且显式开启时才渲染。 |
| `gateway.hpa.*` / `msgworker.hpa.*` / `agentWorker.hpa.*` / `botWorker.hpa.*` | HPA v2；默认 CPU 70%，可换成自定义 metrics。 |
| `migration.enabled` / `migration.backoffLimit` / `migration.activeDeadlineSeconds` | PostgreSQL 迁移 Job。 |
| `networkPolicy.enabled` / `networkPolicy.egress.*` | 应用 NetworkPolicy；默认关闭。 |
| `metrics.enabled` / `metrics.serviceMonitor.enabled` | `/metrics` Pod 注解和 Prometheus Operator ServiceMonitor。 |
| `config.gateway` / `config.msgworker` / `config.agentWorker` / `config.botWorker` | 覆盖 `files/*.yaml` 的 ConfigMap 配置。 |

### existingSecret

`existingSecret` 的 key 名就是应用环境变量名。至少需要：

| Key | 用途 |
| --- | --- |
| `POSTGRES_DSN` | `nonoka-migrate` 和所有应用的 PostgreSQL DSN。 |
| `MONGODB_URI` | MongoDB 连接串；例如 `mongodb://mongo:27017/nonoka_im?replicaSet=rs0`。kind Secret 使用 lab manifest 的 `mongo` Service；manifest 仍保留 `mongodb` alias 以兼容旧 values。 |
| `AUTH_JWT_SECRET` | 用户 access/refresh token 签名密钥。 |
| `INTERNAL_PUSH_TOKEN` | gateway 内部 PushService 认证；缺失时 fail closed。 |
| `AGENT_WORKER_JWT_SECRET` | Agent/Bot 发送 token 签名密钥，gateway 和 agent-worker 必须一致。 |
| `AGENT_SECRET_KEY` | Agent 凭据加密材料。 |
| `BOT_SECRET_KEY` | Bot 凭据加密材料；未设置时可以回退 `AGENT_SECRET_KEY`，但建议独立。 |
| `MEDIA_URL_SECRET` | 签名媒体 URL；未设置时回退 `AGENT_SECRET_KEY`。 |
| `OPENFGA_API_TOKEN` | OpenFGA preshared key。 |

可选 key：`REDIS_ADDR`、`REDIS_PASSWORD`、`REDIS_USERNAME`、`OPENFGA_STORE_ID`、`OPENFGA_MODEL_ID`、`OBSERVABILITY_METRICS_TOKEN`、`OBSERVABILITY_PPROF_TOKEN`。chart 的 values 会优先注入显式环境变量；envFrom 中的同名 key 不会覆盖显式 `env`。`values-ha.yaml` 不写死数据端点，因此生产还需要提供 `REDIS_ADDR`、`KAFKA_BROKERS`（放在 Secret 或 `data.*` values 中）。生产建议把 provider key（例如 `DEEPSEEK_API_KEY`）也放进同一个 Secret，或使用外部 secret 注入。

pprof 默认关闭。只有 lab profile（`values-ha-lab.yaml` / `values-kind.yaml`）显式设置 `observability.pprofDisabled: false`；此时必须同时提供 `OBSERVABILITY_PPROF_TOKEN`，否则 `NONOKA_ENV=production` 的启动检查会拒绝 unprotected pprof。`scripts/k8s-up.sh` 会在 lab Secret 中生成这个 token，且不会打印它。不要把 lab 的 pprof 开关带到默认/生产 values。

## 2. 安装与迁移

组件 profile 示例：

```bash
# IM-only（chart 默认）
helm upgrade --install nonoka deploy/helm/nonoka-im -n nonoka \
  -f deploy/helm/nonoka-im/values-im.yaml \
  --set existingSecret=nonoka-im-secrets --wait

# IM + 外部 Bot
helm upgrade --install nonoka deploy/helm/nonoka-im -n nonoka \
  -f deploy/helm/nonoka-im/values-im-bot.yaml \
  --set existingSecret=nonoka-im-secrets --wait

# 完整 Agent 平台
helm upgrade --install nonoka deploy/helm/nonoka-im -n nonoka \
  -f deploy/helm/nonoka-im/values-full.yaml \
  --set existingSecret=nonoka-im-secrets --wait
```

HA profile 直接使用各自的 values 文件：

```bash
# IM-only HA
helm upgrade --install nonoka deploy/helm/nonoka-im -n nonoka \
  -f deploy/helm/nonoka-im/values-im-ha.yaml \
  --set existingSecret=nonoka-im-secrets --wait

# IM + Bot HA
helm upgrade --install nonoka deploy/helm/nonoka-im -n nonoka \
  -f deploy/helm/nonoka-im/values-im-bot-ha.yaml \
  --set existingSecret=nonoka-im-secrets --wait
```

完整 HA 安装示例：

```bash
kubectl create namespace nonoka
kubectl -n nonoka create secret generic nonoka-im-secrets --from-env-file=nonoka.env
helm upgrade --install nonoka deploy/helm/nonoka-im \
  --namespace nonoka \
  -f deploy/helm/nonoka-im/values-ha.yaml \
  --set existingSecret=nonoka-im-secrets \
  --set openfga.storeId=YOUR_STORE_ID \
  --set openfga.modelId=YOUR_MODEL_ID \
  --set gateway.publicUrl=wss://nonoka.example.com/ws \
  --wait --timeout 15m
```

IM-only 仍需要 OpenFGA 和一个 32+ 字节的 `AGENT_SECRET_KEY`；`BOT_SECRET_KEY` 未设置时回退到它。`values-im.yaml` 只控制是否启动 Agent/Bot worker，不会隐藏 gateway 的 Agent/Bot HTTP API。完整依赖、Secret 和 API 范围见 [deployment-matrix.md](deployment-matrix.md)。

`values-ha.yaml`、`values-im-ha.yaml` 和 `values-im-bot-ha.yaml` 默认使用 Traefik，不需要 nginx annotations；如果存量环境必须继续使用 ingress-nginx，再在对应 HA profile 上叠加 `values-ha-nginx.yaml`。ingress-nginx 已 EOL，新部署推荐 Traefik 或 Gateway API，HA lab 的 `values-ha-lab.yaml` 也默认 Traefik。

`nonoka.env` 至少包含上一节的 required keys；不要把它提交到仓库。`helm upgrade --install` 是幂等的，但每次 upgrade 都会按 values 重置 Deployment 副本数；如果副本由 HPA 管理，不要让 values 的 replicas 与 HPA 的 `minReplicas` 冲突。

### 迁移 Job

chart 把 `cmd/nonoka-migrate` 渲染成 Helm `pre-install,pre-upgrade` hook Job，名字是 `<fullname>-migrate`，默认 `backoffLimit: 2`、`activeDeadlineSeconds: 600`、`helm.sh/hook-delete-policy: before-hook-creation`。Job 设置 `DB_MIGRATE=on`，应用 Deployment 统一设置 `DB_MIGRATE=off`，因此不会出现多个副本并发跑 goose / `CREATE INDEX CONCURRENTLY`。

`helm ... --wait` 会等待 hook Job 成功；失败会阻塞 release。先看 `kubectl -n nonoka logs job/nonoka-nonoka-im-migrate`，再检查 `POSTGRES_DSN`、PostgreSQL 就绪和网络策略。pre-install hook 在 chart 的 ServiceAccount 创建之前运行，因此 migration Job 使用 namespace 的 `default` ServiceAccount 并关闭 token automount；它只访问 PostgreSQL，不需要 Kubernetes API。不要通过 PgBouncer 跑迁移：migration runner 需要 session-level advisory lock。

迁移遵循 expand/contract：先发布向后兼容的 additive schema 变化，旧代码继续读写；等所有副本升级完成、旧写入路径消失后，再在后续 release 删除列/索引。不要把 destructive migration 和依赖新 schema 的应用代码放进同一个 release。chart 的 hook Job 在每次 upgrade 前都会运行；如果由平台团队管理迁移，设置 `migration.enabled=false` 并把迁移纳入独立的 release 流程。

## 3. 探针、终止和连接排空

gateway 默认探针：

| 探针      | 路径       | 语义                                                                       |
| --------- | ---------- | -------------------------------------------------------------------------- |
| startup   | `/healthz` | 进程已启动；failureThreshold 30，给冷启动和 migration 后的首次连接留时间。 |
| liveness  | `/healthz` | 只证明进程还活着；共享依赖慢时不应重启 gateway。                           |
| readiness | `/readyz`  | Redis 可达且 gateway 未进入 drain；drain 开始后立即返回 503。              |

终止顺序（gateway）：

1. Pod 被删除后进入 `Terminating`，EndpointSlice 逐步移除该 Pod；Service 不应再把新连接发过来。
2. `preStop` 执行 `sleep 10`。这不是 drain，只是给 kube-proxy/Ingress/LB 传播 endpoint 变化的时间。
3. 进程收到 SIGTERM；Kratos 执行 `BeforeStop`。gateway 先 `BeginDrain()`，`/readyz` 返回 503，然后停止 Redis 心跳广告，避免新会话再路由到本节点。
4. WebSocket server 对每条连接发 `CloseGoingAway`（1001）close frame，停止接受新 upgrade，并等待 handler/连接结束。内部 drain deadline 是 25s。
5. 25s 内未完成的连接被 force close，`nonoka_gateway_shutdown_timeout_total` 增加。随后 Kratos 停止 HTTP/gRPC transport，`AfterStop` 关闭 Kafka producer 和 peer bus，最后进程退出。

chart 默认 `gateway.terminationGracePeriodSeconds: 60`、`preStopSleepSeconds: 10`、应用 `StopTimeout: 30s`、WebSocket drain 上限 25s。最坏路径是 10s preStop + 30s 应用停止 = 40s，距离 60s 还有 20s 余量；如果把 grace 降到 45s，余量只剩 5s，任何 Redis 慢调用或连接清理抖动都会让 kubelet 发 SIGKILL。msgworker/agent-worker/bot-worker 使用 5s preStop + 30s StopTimeout = 35s，默认 60s 同样有充足余量。

readiness 503 只表示“不要把新流量发给我”，不保证旧连接立即断开；客户端必须依赖 WebSocket close frame 和 SDK 重连。gateway 正常 drain 时不应出现 `shutdown_timeout_total` 增长；增长说明连接或 handler 超出 25s，应查长连接处理、Redis 清理和客户端是否配合关闭。

## 4. PDB、Deployment rollout 和 HPA scale-down

三者解决不同问题，不能互相替代：

| 机制 | 作用对象 | 是否受 PDB 保护 |
| --- | --- | --- |
| PDB `maxUnavailable` | 自愿驱逐（节点 drain、升级、cluster-autoscaler） | 是；PDB 通过 eviction API 生效。 |
| Deployment rolling update | 控制器直接删除旧 ReplicaSet 的 Pod | 否；`maxUnavailable: 0` / `maxSurge: 1` 和 readiness 才是 rollout 的容量保护。 |
| HPA scale-down | HPA 直接改 Deployment 的 replicas | 否；需要 `behavior.scaleDown` stabilization 和足够的 `minReplicas`。 |
| `kubectl delete pod` / fault drill | 直接删除 Pod | 否；这是故意绕过 PDB 的故障注入。 |

chart 的 PDB 在 `pdb.enabled=true` 且**有效副本数** `max(replicas, hpa.minReplicas)` 大于 1 时渲染，所以 `replicas=1 + hpa.minReplicas=2` 不会漏掉 PDB。gateway 的 HA 参考值通常设置 `maxUnavailable: 1`，保证节点 drain 时至少保留一个 gateway；`unhealthyPodEvictionPolicy: AlwaysAllow` 避免不健康 Pod 阻塞节点维护。PDB 不阻止 Deployment 在滚动更新时按 strategy 删除 Pod，所以 gateway 必须使用 `maxUnavailable: 0`，让新 Pod Ready 后再终止旧 Pod。

HPA 开启时 Deployment 的 `spec.replicas` 使用 `hpa.minReplicas`，避免一次 `helm upgrade` 把 HPA 已扩的副本数打回 values。HPA 默认用 CPU 70%，并设置 300s scale-down stabilization、每 120s 最多缩 1 个 Pod。CPU 只是起点：gateway 的连接数和 msgworker 的 Kafka lag 更接近真实容量信号，生产应优先用自定义 metrics；msgworker 的 lag 扩缩容用 KEDA 的 Kafka scaler 通常比 CPU HPA 更合适。gateway `minReplicas` 不要低于 2，否则 PDB、rollout 和单 Pod 故障都会让公共 WS 不可用。

`values-ha.yaml` 的 hostname topology spread 使用 `minDomains: 2`（Kubernetes 1.28+；chart 在 1.27 自动去掉该字段），确保至少两个可调度域；仅有 `maxSkew: 1` 时，单节点仍可能合宿全部副本。`values-ha-lab.yaml` 让 control-plane 也可调度应用，保证 drain 一个 worker 后仍有足够节点。

## 5. Ingress 与多 gateway

公共 WebSocket 只暴露一个 URL，例如 `wss://im.example.com/ws`，由 Ingress/Service 把新连接分到任意 gateway。客户端不应拿到每个 Pod 的地址；`gateway.publicUrl` 就是所有客户端看到的公共 URL。

HA profile 默认使用 Traefik（`values-ha.yaml`、`values-im-ha.yaml`、`values-im-bot-ha.yaml`、`values-ha-lab.yaml`），WebSocket 不需要额外 annotations；只有存量 ingress-nginx 环境才叠加 `values-ha-nginx.yaml`。ingress-nginx 已于 2026-03 EOL，新部署推荐 Traefik 或 Gateway API 实现。chart 只在 `ingress.className` 包含 `nginx` 时注入 nginx annotations。

legacy ingress-nginx 参考 annotations（仅 `values-ha-nginx.yaml` 路径）：

```yaml
nginx.ingress.kubernetes.io/proxy-read-timeout: "3600"
nginx.ingress.kubernetes.io/proxy-send-timeout: "3600"
nginx.ingress.kubernetes.io/proxy-buffering: "off"
```

Traefik lab 值使用 hostless Ingress + `gateway.publicUrl`；生产可以用 host/TLS，chart 从第一个 host 和 TLS 配置推导 WS URL。读/写超时必须大于 gateway heartbeat timeout（默认 90s）和客户端空闲间隔；3600s 给长连接留足余量。TLS 终止在 Ingress 时，`gateway.publicUrl` 使用 `wss://`，chart 在 ingress 打开时注入 `TRUST_PROXY_HEADERS=true`。

不需要 sticky session。gateway 把会话、路由和设备索引放在 Redis；客户端重连到任一 gateway 后可以恢复订阅和 run stream。不要配置 `upstream-hash-by: $remote_addr` 之类的会话黏性，它会在 Pod 故障时把用户固定到不可用节点并造成负载倾斜。

每个 gateway 在 Redis 心跳里广告自己的 `GATEWAY_GRPC_ADDR`，msgworker/agent-worker 通过 headless `gateway-grpc` Service 或显式 per-pod 地址把推送发给持有会话的节点。不要把 `GATEWAY_GRPC_ADDR` 指向一个负载均衡的 ClusterIP 后假设 gRPC 会按会话路由；公共 WS Service 和内部 gRPC 发现是两条不同的路径。

## 6. 依赖策略

chart 永远不创建 PostgreSQL、Redis、MongoDB、Kafka 或 OpenFGA。这样做是为了避免把有状态系统的备份、升级、TLS、认证和容量责任藏进应用 chart。

生产建议：

- PostgreSQL 使用托管服务或成熟 operator，单独管理备份/PITR、连接预算和迁移窗口。
- Kafka 使用托管服务或 operator，至少 3 broker、RF=3、`min.insync.replicas=2`。
- MongoDB 使用 replica set 或托管服务，明确 write concern 和备份策略。
- Redis 使用托管服务或 operator，明确 eviction 策略；消息正文不放在 Redis。
- OpenFGA 使用持久 datastore 和固定 store/model；生产关闭 auto bootstrap。

`deploy/k8s/lab/deps.yaml` 是 DEV/LAB ONLY 的单节点依赖：PostgreSQL 15、Redis 7、MongoDB 7 single-node `rs0`、Kafka 3.8.1 single-node KRaft、OpenFGA v1.8.0 memory。全部使用 emptyDir、单副本、明文和默认/固定 lab 凭据；Pod 重建就丢数据。它只用于验证应用层故障切换，不能证明数据库/Kafka 的高可用。MongoDB 同时提供 `mongo` 和 `mongodb` 两个 Service 名，兼容旧 lab values；chart 的 kind Secret 和 replica-set member 都使用 `mongo:27017`。

## 7. NetworkPolicy 与 kind CNI

chart 支持 `networkPolicy.enabled`，默认关闭，并且只为已启用的组件渲染策略。开启后，模板允许：

- Ingress controller 和 monitoring namespace 访问 gateway/worker 端口；
- 应用 namespace（`networkPolicy.ingressNamespace`，默认 release namespace）访问 gateway HTTP/gRPC 和 worker health/metrics；
- 应用访问 DNS；
- 应用访问 PostgreSQL/Redis/MongoDB/Kafka/OpenFGA 的 data ports（含 Sentinel 26379、Redis Cluster bus 16379、OTLP 4317/4318、Meilisearch 7700）；
- 应用访问 HTTPS 出口（provider API、对象存储等）。

`networkPolicy.egress.appNamespace` 只控制应用 egress，不再同时控制 ingress；比如依赖在独立 namespace 时，不会切断同 release namespace 的 worker→gateway 流量。如果依赖在 release namespace 之外，需要把它们加入 `networkPolicy.egress.dataCIDRs`；只填端口不会自动放行外部地址。需要访问公网 HTTP（不是 HTTPS）时，应显式增加 `80` 端口规则，而不要打开 `allowAllEgress`。

kubelet probe 从 node IP 发起；在 Calico/Cilium 下把节点网段放进 `networkPolicy.probeCIDRs`，否则 Probe 可能被策略阻断。NodePort/LoadBalancer 且未启用 Ingress 时，把入口 CIDR 放进 `networkPolicy.gatewayPublicCIDRs`。migration Job 也有独立的 NetworkPolicy，允许访问 PostgreSQL。

`networkPolicy.ingressController.podSelector` 和 `networkPolicy.monitoring.podSelector` 可以写完整 `LabelSelector`（`matchLabels`/`matchExpressions`），也可以写 bare label map；chart 的 `nonoka.labelSelector` helper 会把 bare map 包装成 `matchLabels`，不会再把 `app.kubernetes.io/name` 这类字段原样渲染后被 API server 丢掉。`values-ha-lab.yaml` 仍显式写成 `matchLabels`，便于 review 渲染结果；升级 chart 后建议用 `helm template` 确认最终 `podSelector` 不是 `{}`。

`probeCIDRs` 只应包含 kubelet/节点来源（kind 下是 docker 网络 `172.16.0.0/12`），**不要**把 `192.168.0.0/16` 或 `10.0.0.0/8` 整个 Pod CIDR 加进去；NetworkPolicy 的 `ipBlock` 无法区分节点和 Pod，否则所有 namespace 的 Pod 都会被当成 probe 放行。

## 8. HA kind lab（1 control-plane + 3 workers）

多节点 HA lab 的入口是 `scripts/k8s-up.sh`，默认 `MODE=ha`、`PROFILE=full`：

```bash
make k8s-up
# 等价于
./scripts/k8s-up.sh
```

前置工具：Docker、kind、kubectl、Helm v3、Go、openssl、curl、jq、base64、awk。脚本会先检查工具和 Docker daemon，缺少任何一个都会直接报错。

HA lab 执行：

1. 按 `deploy/k8s/kind/cluster-ha.yaml` 创建 `nonoka-ha` kind cluster（1 control-plane + 3 workers，`disableDefaultCNI`，pod subnet `192.168.0.0/16`，NodePort 30080 映射宿主 18000）。如果同名集群的节点数不是 4，或使用 kindnet 而不是 Calico，脚本会失败并提示显式删除，不会静默复用。
2. 去掉 control-plane 的 `NoSchedule` taint，让 CP 同时承载 lab 依赖和应用。
3. 从宿主预加载 `nonoka-im:dev`、PostgreSQL/Redis/MongoDB/Kafka/OpenFGA、Calico、metrics-server、Traefik v3.8.0 和 netshoot 镜像。
4. 在等待节点 Ready 之前安装 `deploy/k8s/lab/addons/calico.yaml`，等待 `calico-node`/`calico-kube-controllers`，再等待 4 个节点 Ready。
5. 安装 metrics-server（Aliyun 镜像、`--kubelet-insecure-tls`），等待 `metrics.k8s.io` APIService 和 `kubectl top nodes`。
6. 用 Helm 从 vendored `traefik-43.1.0.tgz` 安装 Traefik（2 副本，`traefik` ingressClass，NodePort 30080）。
7. apply `deploy/k8s/lab/deps.yaml`，重建 `mongo-rs-init` Job，等待五个依赖 Deployment 和 Job。
8. 创建/复用 `nonoka-im-secrets`，生成 `AUTH_JWT_SECRET`、`INTERNAL_PUSH_TOKEN`、`AGENT_WORKER_JWT_SECRET`、`AGENT_SECRET_KEY`、`BOT_SECRET_KEY`、`MEDIA_URL_SECRET`、`OBSERVABILITY_PPROF_TOKEN`；DSN/Mongo/Redis/OpenFGA token 使用 lab 固定值。pprof token 只在 lab 使用，脚本不会打印它。
9. 对 `svc/openfga` 做临时 port-forward（默认宿主 18080），调用 `cmd/authz-migrate model`，把 store/model ID 写回 Secret；已有且仍存在的 store/model 会跳过。
10. `helm upgrade --install nonoka deploy/helm/nonoka-im -n nonoka -f values-ha-lab.yaml`，显式传 `existingSecret`、OpenFGA ID/API URL、镜像和 `gateway.publicUrl`。脚本不强制 gateway 副本数，使用 `values-ha-lab.yaml` 的 2/3/2/2 和 HPA 下限。
11. 等待所有应用 Deployment available，检查 PDB/HPA/Ingress/NetworkPolicy 数量和 gateway `/healthz`、`/readyz`。

成功后：

```bash
curl -fsS http://127.0.0.1:18000/healthz
curl -fsS http://127.0.0.1:18000/readyz
kubectl --context kind-nonoka-ha -n nonoka get nodes,pods,svc,pdb,hpa
```

可用覆盖：`MODE=single` 使用旧单节点 `cluster.yaml`；`PROFILE=im|im-bot|full` 控制启用组件；`CLUSTER_NAME`、`NAMESPACE`、`RELEASE`、`HOST_PORT`、`OPENFGA_LOCAL_PORT` 可改；`SKIP_BUILD=1` 复用已构建镜像；`SKIP_ADDONS=1` 复用已有 CNI/metrics-server/Traefik；`SKIP_IMAGE_LOAD=1` 跳过 kind load。

重复运行是幂等的：复用集群、Secret、OpenFGA store/model 和 Helm release；不会把 gateway 重置到 1 副本。清理：

```bash
make k8s-down
./scripts/k8s-down.sh --keep-cluster
./scripts/k8s-down.sh --keep-namespace
```

`--keep-cluster` 保留 kind 节点和 addons，只卸载 release/namespace；默认删除整个 `nonoka-ha` 集群，Calico/metrics-server/Traefik 一并清除。

## 9. Single-node quick lab

`make k8s-kind-up` 是 `MODE=single` 的别名，仍使用 `deploy/k8s/kind/cluster.yaml` 和 kindnet；`values-kind.yaml` 启动全部四个 workload，gateway Service 使用 NodePort 30080，kind 的 `extraPortMappings` 把它映射到宿主 18000：

```bash
make k8s-kind-up
```

脚本执行：

1. 检查工具和 Docker daemon；已有 `nonoka-ha`（或 `CLUSTER_NAME`）kind cluster 且节点数为 1 时复用，否则按 `deploy/k8s/kind/cluster.yaml` 创建单节点集群。若同名集群有 4 个节点，脚本会拒绝复用，请设置 `CLUSTER_NAME=nonoka` 或先运行 `make k8s-down`。
2. `docker build -t nonoka-im:dev .`，然后 `kind load docker-image` 把应用和 PostgreSQL/Redis/MongoDB/Kafka/OpenFGA 依赖镜像从宿主加载到节点，避免 kind 节点无法访问 Docker Hub。
3. 创建 `nonoka` namespace，apply `deploy/k8s/lab/deps.yaml`，等待五个 Deployment available 和 `mongo-rs-init` Job 完成。
4. 生成/复用 `nonoka-im-secrets`：`AUTH_JWT_SECRET`、`INTERNAL_PUSH_TOKEN`、`AGENT_WORKER_JWT_SECRET`、`AGENT_SECRET_KEY`、`BOT_SECRET_KEY`、`MEDIA_URL_SECRET`、`OBSERVABILITY_PPROF_TOKEN` 使用 `openssl rand -hex 32`；PostgreSQL/MongoDB DSN 和 OpenFGA token 使用 lab 固定值。
5. 对 `svc/openfga` 做临时 port-forward，等待 `/healthz`，调用 `cmd/authz-migrate model`（携带 `OPENFGA_API_TOKEN`）写入授权模型，把 store/model ID 写回 Secret；已有且仍存在的 store/model 会跳过。
6. `helm upgrade --install nonoka deploy/helm/nonoka-im -n nonoka -f values-kind.yaml`，注入 `existingSecret`、OpenFGA ID、NodePort 30080、镜像和 `gateway.publicUrl`。
7. 等待所有应用 Deployment available，打印 nodes/pods/services/PDB/HPA；`values-kind.yaml` 默认 2 个 gateway，脚本不会把副本重置为 1。

成功后：

```bash
curl -fsS http://127.0.0.1:18000/healthz
curl -fsS http://127.0.0.1:18000/readyz
kubectl -n nonoka get pods -o wide
kubectl -n nonoka get svc
```

NodePort 30080 通过 kind `extraPortMappings` 暴露为宿主 `18000`；WebSocket 是 `ws://127.0.0.1:18000/ws`，HTTP 健康检查也是 `http://127.0.0.1:18000`，不是 `http://127.0.0.1:30080`。如果 18000 被占用，需要修改 cluster.yaml 后重建 kind cluster；Service 的 30080 不能大于 32767。如果本地 8080 已被其他 OpenFGA/demo 占用，用 `OPENFGA_LOCAL_PORT=18080 make k8s-kind-up` 只改变 bootstrap 的 host port。

常用调试：

```bash
kubectl -n nonoka get deploy,sts,pod,svc
kubectl -n nonoka logs deploy/nonoka-nonoka-im-gateway --tail=200
kubectl -n nonoka logs deploy/nonoka-nonoka-im-msgworker --tail=200
kubectl -n nonoka describe pod -l app.kubernetes.io/component=gateway
kubectl -n nonoka exec deploy/mongo -- mongosh --quiet --eval 'rs.status().ok'
```

重复运行 `make k8s-kind-up` 会复用集群、Secret 和 OpenFGA ID，并通过 Helm upgrade 保持 `values-kind.yaml` 的副本数。清理：

```bash
make k8s-kind-down
./scripts/k8s-kind-down.sh --keep-cluster
./scripts/k8s-kind-down.sh --keep-namespace
```

`--keep-cluster` 保留 kind 节点但删除 namespace；`--keep-namespace` 保留 namespace 和依赖（emptyDir 数据仍在 Pod 生命周期内），适合反复跑 Helm。`make k8s-kind-down` 默认全部删除。

## 10. Fault drills

### 10.1 命令与选择器

```bash
make k8s-fault-gateway
make k8s-fault-msgworker
make k8s-fault-agent

# 等价于直接调用；可用环境变量覆盖默认值
./scripts/k8s-fault.sh gateway
./scripts/k8s-fault.sh msgworker
./scripts/k8s-fault.sh agent        # D1 graceful + D2 SIGKILL
./scripts/k8s-fault.sh agent d2     # 只跑 SIGKILL
./scripts/k8s-fault.sh all
```

脚本默认 `CLUSTER_NAME=nonoka-ha`、`KUBE_CONTEXT=kind-nonoka-ha`、`NAMESPACE=nonoka`、`RELEASE=nonoka`、`BASE_URL=http://127.0.0.1:18000`、`WS_URL=ws://127.0.0.1:18000/ws`、`USERS=40`、`RATE=1`、`DURATION=120s`、`COOLDOWN=10s`、`FAULT_DELAY=30`。`FAULT_DELAY` 必须小于 `DURATION`，否则 load 已经结束才注入故障。若集群或 namespace 改名，同时设置 `CLUSTER_NAME`/`KUBE_CONTEXT`/`NAMESPACE`/`RELEASE`。

> `total_acked` 是 gateway 的 publish acceptance（HTTP/WS send 已被接受进入 outbox），不是客户端 notify ACK。持久化门槛始终是 MongoDB 文档数 `>= total_acked`。

chart 的 selector 是：

```text
gateway:   app.kubernetes.io/name=nonoka-im,app.kubernetes.io/component=gateway
msgworker: app.kubernetes.io/name=nonoka-im,app.kubernetes.io/component=msgworker
```

脚本优先使用上述 selector；找不到 Running Pod 时，依次回退到 `app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=<component>` 和按 Pod 名称匹配 `app.kubernetes.io/name=nonoka-im`。chart 改名后可用 `GATEWAY_SELECTOR` / `MSGWORKER_SELECTOR` 覆盖。Kafka 和 MongoDB 分别按 `app.kubernetes.io/name=kafka` / `app.kubernetes.io/name=mongo` 发现，也可用 `KAFKA_POD` / `MONGO_POD` 指定。

脚本输出到 `test/loadtest/reports/k8s-fault-<timestamp>/`（已被 `.gitignore` 忽略）：`gateway.json` 或 `msgworker.json`、`loadtest.log`、`tokens-<users>.csv`、`metrics/`、`summary.json`、`summary.md`。token 文件模式由 loadtest 设置为 0600。`all` 会在 `<timestamp>/gateway/` 和 `<timestamp>/msgworker/` 下分别写一份报告。

### 10.2 gateway drill

流程：

1. 用 `-setup-only` 注册/登录 40 个用户并保存 token，避免 bcrypt/login 污染测量窗口。
2. 以 `-mode sdk -users 40 -msg-rate 1 -warmup 5s -duration 120s -cooldown 10s -gateways $WS_URL` 启动 SDK 压测；每个用户按 ring 发 P2P 消息。
3. 约 30s 后，记录所有 gateway Pod 的 `/metrics` 快照，直接删除一个 gateway Pod；要求 Deployment 至少有 2 个 Ready 副本，否则脚本拒绝运行。
4. 等待被删 Pod 消失、Deployment 回到期望副本数并全部 Ready；统计恢复耗时。
5. 等 loadtest 完成，等待 Kafka consumer group Stable 且 lag 0，读取 Mongo 中自 load 开始时间后创建的 `messages` / `inboxes` / `mention_inboxes` 文档数。
6. 等 Kafka consumer group 回到 Stable/lag 0，要求 `im-messages-dlq` end-offset delta 为 0；gateway 故障也不允许把消息送进 DLQ。
7. 解析 loadtest JSON，要求 `reconnects > 0`、`total_acked / total_sent >= 0.99`、Mongo 文档数 `>= total_acked`。
8. 若 `/metrics` 可达，比较故障前后仍在运行的 gateway Pod 的 `nonoka_gateway_shutdown_timeout_total`；任何存活 Pod 的计数增长都失败。被删除 Pod 的 before 计数会随 Pod 消失，脚本不会伪造它的 after 值。

期望证据和失败解释：

| 证据 | 含义 |
| --- | --- |
| `reconnects > 0` | 被删 gateway 上的 SDK 连接确实断开并重连到另一个 Pod；为 0 说明故障没打中连接、Service 只有一个后端，或客户端没有自动重连。 |
| ACK ratio ≥ 99% | 删除期间已接受的 publish 基本都收到了 Kafka ACK；比例低通常表示客户端在故障窗口写了已断开的 socket，或 gateway 在 close 前丢帧。 |
| Mongo docs ≥ ACKed | 已 ACK 的消息最终持久化；低于 ACKed 说明 Kafka 消费/Mongo 写入或 lag 等待有问题。P2P 每个消息写两个 inbox 副本，所以 inbox 文档数通常是 ACKed 的约 2 倍。 |
| Kafka Stable/lag 0 | gateway 故障不应让消费停摆；lag 不归零要查 msgworker，而不是只重启 gateway。 |
| DLQ delta 0 | 已 ACK 的消息不应在消费侧变成 poison；DLQ 增长按失败处理。 |
| shutdown_timeout 不增长 | 25s drain 足够；增长说明有连接/handler 超时，需要查客户端关闭、Redis 清理和长 handler。 |

常见失败：`reconnects=0` 先确认 `kubectl get pods -l app.kubernetes.io/component=gateway` 有两个 Ready Pod，且 `WS_URL` 指向 Service NodePort 而不是某个 Pod；ACK 低但 Mongo 正常时看 loadtest.log 的 send/connect failures；Mongo 低但 lag 0 时看 msgworker 日志和 DLQ。

### 10.3 msgworker drill

流程：

1. 同样 setup token、启动 SDK load。
2. 约 30s 后记录 msgworker `/metrics`，删除一个 msgworker Pod；单副本也能做，因为 Kafka 会保留未提交消息，但恢复期间消费暂停。
3. 等待替代 Pod Ready，等 loadtest 完成。
4. 通过 Kafka Pod 内的 `kafka-consumer-groups.sh` 轮询 `msgworker-group`，要求 `STATE=Stable` 且所有 partition `LAG=0`，超时 `LAG_TIMEOUT`（默认 240s）。
5. 读取 `im-messages-dlq` 的 end offsets，要求相对 baseline delta 为 0；如果 msgworker `/metrics` 可达，还要求 `nonoka_msgworker_kafka_dlq_total` 不增长。
6. 要求 Mongo 持久化文档数 `>= total_acked`。

失败解释：

- lag 不归零：先看 `kubectl -n nonoka get pods` 和 msgworker `/readyz`；readiness 会检查 Kafka consumer、PostgreSQL、MongoDB。再确认 topic 12 partitions、consumer group 没被别的进程占用、替代 Pod 没有被 NetworkPolicy/资源限制卡住。
- DLQ 增长：说明消息在 `max_retries` 后仍失败；查 `im-messages-dlq` 的消息和 msgworker 日志。不要把 DLQ 非零解释成“故障转移成功”。
- Mongo 少：如果 lag 已 0 且 DLQ 0，可能是 loadtest ACK 计数包含尚未提交的窗口或 Mongo 写入异常；查 `nonoka_msgworker_messages_processed_total` 和 Mongo 连接。

### 10.3.1 msgworker 停滞恢复

生产或 lab 中出现 `NonokaMsgworkerConsumerStalled` / `NonokaMsgworkerCommitStalled` / `NonokaMsgworkerHandlerStalled` 时，不要先删 Pod。按 [observability.md](observability.md) 的 runbook 确认 lag 数据未过期、transient retry 和 DLQ 写失败没有增长，再用有界脚本：

```bash
# 默认 dry-run，读取每个 ready Pod 的 /metrics（3 个样本，间隔 30s）
./scripts/msgworker-recover.sh --namespace nonoka

# 显式执行：注解 Deployment -> rollout restart -> rollout status
./scripts/msgworker-recover.sh --namespace nonoka --execute \
  --audit-file /tmp/msgworker-recover.log
```

脚本通过 `app.kubernetes.io/component=msgworker` 标签发现 Deployment 和 Pod。metrics 端口默认 `18001`，可用 `MSGWORKER_PROBE_PORT` 覆盖；设置 `METRICS_TOKEN` 后脚本改用 `kubectl exec` + `wget` 带 `Authorization` 读取 token 保护的 `/metrics`。无 token 时先试 apiserver pod proxy，失败后自动回退到 `kubectl exec`（NetworkPolicy 常见：允许 kubelet 探针但挡住 apiserver→pod）。冷却 30m、6h 内最多 3 次，状态存在 Deployment 的 `nonoka.im/last-recovery-at` 和 `nonoka.im/recovery-count` 注解。恢复不会修改 Kafka offset，未提交消息按 at-least-once 语义重放。

### 10.4 agent drill（D1 graceful / D2 SIGKILL）

`./scripts/k8s-fault.sh agent` 先用 `cmd/agent-load` 的 `-setup-only -state-file` 创建用户/agent，再以 `-state-file` 启动长 cooldown 的 Agent load。默认 `AGENT_USERS=8`、`AGENT_HOT_AGENTS=0`（每用户一个 agent，避免多个用户共享 agent 时打满 per-agent daily-run quota）、`AGENT_RATE=1` msg/s/user。lab values 已把 `run_timeout=10s`、`lease=15s`、`heartbeat=3s`、`sweep_interval=2s`、`max_attempts=10`，fake runtime delay 设为 2s（代码默认 150ms，lab 故意放慢），便于在几十秒内观察 lease/sweeper。

D1 在 load 中正常 `kubectl delete pod`，预期在 preStop + `AGENT_SHUTDOWN_GRACE=10s` 内完成或释放运行，不留下过期 lease。D2 用 `--grace-period=0 --force` SIGKILL，预期 survivor 在 lease 过期后由 sweeper 接管：`agent_runs.attempts` 增长、`attempt_id` 变化、`nonoka_agent_worker_stale_runs_requeued_total` 增长。

两类目标都检查：

- 本窗口内 `agent_runs` 全部离开 `queued/running`，没有 `running` 且 `lease_until < now()`；
- 完成的 run 最终有 `reply_msg_id`，`agent_turns` 每个 run 至多一条，Mongo 没有重复 `client_msg_id` 回复；
- Agent Kafka consumer group Stable/lag 0，`agent-events-dlq` end offsets 不变；
- load 的 `send_errors / sent <= 1%` 且有 completed run；
- 每个 agent Pod 的 `/metrics` 快照保留在 `metrics/`，survivor 的 `sweeps_total`/`stale_runs_requeued_total` delta 写入 summary。

D1/D2 分别输出到 `agent-d1/`、`agent-d2/`；`agent d1|d2` 可只跑其中一个。

### 10.5 使用 3-broker Kafka lab

kind lab 的 Kafka 是单 broker、RF=1，只能验证 msgworker 进程故障，不能验证 broker 故障。Kafka broker kill 继续使用 Compose 的 3-broker lab：

```bash
docker compose -p nonoka-im-kafka-ha -f deploy/compose/kafka-ha.yml up -d
# 按 deploy/compose/KAFKA_HA.md 把应用栈指向 kafka-ha-*:19092
REUSE_LOADTEST=1 \
METRICS_URLS='gw1=http://127.0.0.1:8001/metrics,gw2=http://127.0.0.1:8002/metrics' \
./scripts/fault-kafka.sh
```

`scripts/fault-kafka.sh` 通过 `docker kill` 杀 broker，检查 topic RF=3/min ISR=2、consumer group 回到 Stable、lag 0、gateway/msgworker drop 和 DLQ delta 为 0；详细阈值见 [perf-gates.md](../benchmarks/perf-gates.md) 和 [KAFKA_HA.md](../../deploy/compose/KAFKA_HA.md)。

Kubernetes 里的 3-broker Kafka 应由 operator/托管服务提供；本仓库的 chart 不包含它。当前 `scripts/fault-kafka.sh` 的故障注入目标是 Docker 容器，不是 K8s Pod；不要把它直接当作 K8s broker drill 的结果。需要 K8s broker drill 时，用 operator 的 Pod kill/chaos 工具，同时复用同样的 lag/DLQ gate 和 load generator。

## 11. HA drills

`scripts/k8s-ha-drill.sh` 复用 `scripts/lib/k8s.sh` 的发现、Eviction、Kafka/Mongo/Postgres、metrics 和 summary helper。每个 mode 都写 `<OUT_DIR>/<mode>/summary.json`、`summary.md` 和原始证据；缺失测量不会被当成 pass。

```bash
make k8s-drill-pdb
make k8s-drill-drain
make k8s-drill-rollout
make k8s-drill-hpa
make k8s-drill-ingress
make k8s-drill-netpol
make k8s-drill-topology
make k8s-ha-drill          # 全部
```

| mode | 关键动作与门槛 |
| --- | --- | --- |
| `pdb` | 用 Eviction API 驱逐第一个 gateway Pod；等 PDB `disruptionsAllowed=0` 后驱逐第二个，必须收到 429；恢复后 budget 回到 ≥1。 |
| `drain` | SDK load 中 drain 一个 worker（依赖固定在 CP）；要求 drain 成功、gateway reconnects >0、ACK ≥99%、Mongo ≥ ACKed、Kafka lag 0、`shutdown_timeout_total` 不增长；uncordon 后所有 Deployment 恢复。 |
| `rollout` | 先把 gateway/msgworker HPA 冻结在当前副本数（避免 HPA scale-up 干扰），再在 load 中 `kubectl rollout restart` gateway/msgworker/agent；每秒采样 desired/available/ready/unavailable，要求 `availableReplicas` 始终不低于 desired（`maxSurge` 的 Pending Pod 会计入 `unavailableReplicas`，不能简单要求为 0），额外 unavailable ≤ maxSurge，无 Failed Pod；load 门槛同上；结束后恢复 HPA。 |
| `hpa` | 先等待 gateway/msgworker 回到 `minReplicas`（否则前一个 drill 的残留副本会伪造 scale-up），再跑高用户 SDK load；`HPA_CPU_STRESS=1` 时在 gateway/msgworker Pod 内跑有限时长 CPU burner，确保 metrics-server 能触发 scale-up；停止后按 5s 采样 replica，要求每次最多 -1、不低于 `minReplicas`、最终回到 min。 |
| `ingress` | 通过宿主 18000/Traefik 跑 SDK load，`rollout restart` Traefik；要求 reconnects >0、ACK ≥99%、Mongo ≥ ACKed、Kafka lag 0。 |
| `netpol` | 在 `nonoka`、`default`、`monitoring` 和 `traefik` 创建 netshoot Pod；用 `nc -z -w 3` 验证 release namespace 和 monitoring 允许、default 拒绝、traefik namespace 中非 Traefik Pod 拒绝；同时要求 kubelet probes 仍健康。CNI 不是 Calico/Cilium 时直接失败。 |
| `topology` | 统计 gateway/msgworker/agent/bot 在 `nonoka.io/app=true` 节点上的 Running Pod 数，要求 max-min ≤1；同时检查 Deployment 有 topologySpreadConstraints 且无 Pending Pod。 |
| `agent` | 调用 `scripts/k8s-fault.sh agent` 跑 D1/D2，并保留 `fault/agent-d1 | d2/summary.\*`。 |

HPA drill 的默认参数是 `HPA_USERS=100`、`HPA_RATE=2`、`HPA_DURATION=130s`、`HPA_BURN_SECONDS=75`。kind 是单 Docker host，CPU burner 只是为了让 HPA 控制器在有限时间内可观测，不是容量结论；设置 `HPA_CPU_STRESS=0` 可以只靠真实 load，但 CPU 不够时 scale-up gate 会失败，而不是伪造通过。

## 12. 限制

本节只列 Kubernetes/lab 特有限制；数据归属、投递保证、通用容量边界和非目标见 [guarantees-and-limits.md](../design/guarantees-and-limits.md)。这些 lab 结果不构成生产 SLA。

- HA lab 仍是单 Docker host：1 control-plane + 3 worker 只证明调度、PDB、drain、rollout、HPA、Ingress 和 NetworkPolicy 的应用行为；没有 multi-AZ、独立节点故障、磁盘故障或网络分区证明。
- 所有 lab 依赖使用 emptyDir 并固定在 control-plane；Pod 重建或 CP 故障会丢失 PostgreSQL/Mongo/Kafka 数据，OpenFGA memory 会丢失 store/model。
- 单节点快速 lab 使用 kindnet，不执行 NetworkPolicy；只有 Calico 多节点 lab 能验证隔离。
- 不要把单节点 lab 的数字当作生产容量；10k 连接、长时间 soak 和 Bot 大规模 fan-out 都不在当前验证范围。
- Kafka/Redis 的 TLS/SASL 尚未在 lab 中配置；chart 只透传连接参数，生产必须由依赖侧提供认证和加密。
- HPA 默认 CPU 70% 只是起点；gateway 连接数和 msgworker lag 更接近真实容量，得用 custom metrics 或 KEDA。HA drill 的 CPU burner 只用于触发控制器行为，不是容量结论。
- PDB 不能保护 Deployment rollout、HPA scale-down 或直接 `kubectl delete pod`；不要把它当成应用层无损发布的唯一保障。drill 里 PDB 只通过 Eviction API 验证。
- `k8s-up.sh` 在 kind 创建/镜像导入期间可能遇到 kube-controller-manager 因 liveness/leader 选举进入 CrashLoopBackOff；脚本会重建 static pod，必要时重启 control-plane kubelet，并在 Calico Pod 实际 Ready 后继续，而不是把 `rollout status` 超时当成失败。
- 复用 dirty lab 时，脚本会先删除 `agent-quota-*` 的重复 `messages`/`inboxes`/`mention_inboxes` 文档；如果 Mongo 中已有不可修复的索引冲突，仍然建议 `make k8s-down` 后从空 Mongo 重建。
- force-delete 的 Pod 可能留下半开 PostgreSQL 连接；lab 的 Postgres 设置 `idle_in_transaction_session_timeout=30s`、`idle_session_timeout=10min` 和 TCP keepalive 来回收。生产环境也应配置这些参数或连接池探活，否则 orphan session 可能长期持有 advisory lock。
- Agent fake runtime 仍会校验 model catalog（enabled/curated/base URL），但不再要求 provider key；`AGENT_FAKE_RUNTIME=1` 时缺失的 `key_ref` 解析为空密钥，因此 lab Secret 不需要放置占位 `DEEPSEEK_API_KEY`。真实 runtime 仍然 fail closed。
- 单宿主 kind lab 上，Agent D2 的 560 个 run 在 180s drain deadline 附近波动；一次 180s run 还剩 14 个 run，约 20s 后全部完成。脚本默认已改为 300s，避免把单宿主调度抖动误报成 D2 失败；仍可用 `AGENT_DRAIN_TIMEOUT=180` 复现早期时间预算。
- 单 broker lab 在旧配置下（CPU limit 1 + 每 10s 启动 JVM 的 exec readiness probe）会长时间打满 CPU，consumer group 命令超时，partition reader 卡在 kafka-go 无 deadline 的 metadata/offset 读取；drill 会以 `state=unknown lag=...` 失败。lab 现在改用 TCP probe 和 2 CPU limit；`internal/kafka` 给 Reader 的底层连接加默认 `read_timeout`，避免 socket 无限挂起。但 read deadline 只解决无界等待，不增加 broker/Mongo 吞吐：默认 `group-100`/`agent-32` 过载时仍有 residual lag，需要扩容依赖或重启消费者，drill 会保留失败证据。
- 多副本 msgworker 同时启动时曾出现 `kafka topic shape check failed ... still missing after concurrent create` 的 FATAL；`internal/kafka` 现在会在并发创建后重试 metadata 最多约 9s，仍失败的 topic 才进入 FATAL。若仍看到该错误，优先检查 broker metadata 传播和 `KAFKA_ENSURE_TOPICS` 的权限。
- `scripts/k8s-fault.sh` 的 Mongo 持久化计数包含 `messages`、`inboxes` 和 `mention_inboxes`；P2P 的一次 send 通常产生多个文档，所以门槛是 `docs >= ACKed`，不是精确相等。
- 删除 gateway Pod 后，旧 WebSocket 连接会收到 1001 close frame；客户端必须启用自动重连。当前 SDK loadtest 的 `reconnects` 统计包含自动重连和 forced reconnect storm。

## 13. Runbook：常见失败

| 症状 | 优先检查 | 处理 |
| --- | --- | --- |
| `ImagePullBackOff` | `kubectl -n nonoka describe pod ...` 的 Events；镜像名/tag；kind 是否 load 了本地镜像 | `docker build -t nonoka-im:dev .`、`kind load docker-image nonoka-im:dev --name nonoka-ha`；确认 `image.pullPolicy=IfNotPresent`、`image.repository/tag` 与加载的镜像一致。 |
| migration hook 失败 | `kubectl -n nonoka logs job/nonoka-nonoka-im-migrate`；PostgreSQL Pod/Service；`POSTGRES_DSN` | 等 PostgreSQL ready，修正 DSN/网络策略，再 `helm upgrade`；不要把 `migration.enabled=false` 当作修复，除非迁移由另一个流程负责。 |
| gateway 一直 not ready | `kubectl -n nonoka exec <pod> -- wget -qO- http://127.0.0.1:8000/readyz`；Redis Service；Secret | 修 Redis 连接、`REDIS_ADDR`/密码和 NetworkPolicy；drain 中的 503 是预期，不是故障。 |
| Kafka lag 不下降 | msgworker Pod/readyz；`kafka-consumer-groups.sh --describe --group msgworker-group`；topic partitions | 修 msgworker 的 Kafka/PostgreSQL/Mongo 依赖；确认没有多个 consumer group 抢同一个 group；检查资源 limit 和节点压力。 |
| DLQ 非零 | `im-messages-dlq` 内容；msgworker 错误日志；最近 schema/工具变化 | 把 DLQ 当作失败处理；修复后按 `deploy/compose/README.md` / `KAFKA_HA.md` 的 replay 流程处理，不要直接删 topic。 |
| OpenFGA store/model mismatch | Secret 中的 store/model；OpenFGA Pod 是否重建；`OPENFGA_API_TOKEN` | memory lab 重建后旧 ID 失效，重新跑 `make k8s-up`（或 `make k8s-kind-up`）触发检测和 bootstrap；生产固定 store/model、关闭 auto bootstrap，并确认 token 一致。 |
| 宿主 18000 不通 | kind `extraPortMappings`、Service type/nodePort、Pod Ready | HA lab 修改 `deploy/k8s/kind/cluster-ha.yaml`；single lab 修改 `cluster.yaml`。NodePort 是 30080，宿主 18000 是 `extraPortMappings` 映射；确认两者与 Traefik/Service 的 nodePort 一致。 |
| Pod 长时间 `Terminating` | `terminationGracePeriodSeconds`、preStop、finalizer、客户端是否响应 close | 等过 grace（默认 60s）；查 gateway drain 日志和 `shutdown_timeout_total`；不要用 `--force` 掩盖慢关闭问题。 |

## 14. 相关文档

- 部署拓扑、Compose 和 secrets：[deployment.md](deployment.md)
- 组件 profile、依赖/Secret、IM-only API：[deployment-matrix.md](deployment-matrix.md)
- 数据归属、投递语义、故障模型和容量边界：[guarantees-and-limits.md](../design/guarantees-and-limits.md)
- Kubernetes 部署回归与 K8s bench：[k8s-benchmark.md](../benchmarks/k8s-benchmark.md)
- 多节点 HA drill 结果：[2026-12-k8s-ha-drills.md](../benchmarks/reports/2026-12-k8s-ha-drills.md)
- 探针、metrics、日志和告警：[observability.md](observability.md)
- 启动/Kafka/Mongo/Agent 常见问题：[troubleshooting.md](troubleshooting.md)
- Kafka HA / broker fault drill：[KAFKA_HA.md](../../deploy/compose/KAFKA_HA.md)
- perf gate 与故障演练记录：[perf-gates.md](../benchmarks/perf-gates.md)
- loadtest harness：[test/loadtest/README.md](../../test/loadtest/README.md)
