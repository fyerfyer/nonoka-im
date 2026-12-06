# 部署

本文描述仓库提供的 Compose 拓扑、端口、启动顺序和生产部署要点。Compose 文件本身在 [deploy/compose/](../../deploy/compose/)，文件地图见 [deploy/compose/README.md](../../deploy/compose/README.md)。

> 这些 Compose 拓扑是开发 / lab 参考，不是生产编排。生产应把同样的拓扑翻译成 Kubernetes、Nomad 或云托管服务。

Kubernetes 部署使用 `deploy/helm/nonoka-im`：chart 只管理 gateway/msgworker/agent-worker/bot-worker 和迁移 Job，不包含任何数据库或 Kafka。chart 提供 IM-only / IM+Bot / Full 的 single 与 HA profile；组件选择、依赖/Secret 和 IM-only API 范围见 [deployment-matrix.md](deployment-matrix.md)，kind HA lab、PDB/HPA/Ingress、连接排空和多节点故障演练见 [kubernetes.md](kubernetes.md)。

## 1. 拓扑

| 命令 | 拓扑 | 对外端点 | 配置 |
| --- | --- | --- | --- |
| `make demo` | 1 gateway、1 msgworker、1 agent-worker、1 bot-worker、1 MongoDB、1 Kafka、web | HTTP `:8000`、WS `/ws`、web `:3001` | `configs/config.docker.yaml` |
| `make demo-scale` | nginx → 2 gateways、N msgworkers、可选 agent replicas、3 节点 Mongo RS | nginx `:18000`、gateways `:8001`/`:8002`、web `:3001` | `configs/config.scale.yaml`、`agent-worker.yaml`、`bot-worker.yaml` |
| `make demo-perf` | 2 gateways + N msgworkers 的 lean 栈；不启动 web/agent/bot/search/Jaeger | nginx `:18000`、gateways `:8001`/`:8002` | `configs/config.perf.yaml` |
| `make demo-cluster` | Redis Cluster benchmark 拓扑 | nginx `:18000`、gateways `:8001`/`:8002` | `configs/config.cluster.yaml` |
| `make test-deps-up` | 集成测试依赖：PostgreSQL、Redis、MongoDB、Kafka、Meilisearch、OpenFGA | 5433 / 6381 / 27018 / 9093 / 7701 / 8081 | `deploy/compose/test.yml` |

```bash
make demo
docker compose -f docker-compose.yml ps
docker compose -f docker-compose.yml logs -f nonoka-im msgworker agent-worker bot-worker

MSG_WORKERS=6 AGENT_WORKER_REPLICAS=2 make demo-scale
make demo-down
```

`make demo` / `make demo-scale` 从仓库 Dockerfile 构建镜像。`make compose-config` 会验证所有 wrapper 和 standalone 拓扑，不启动容器。

## 2. Compose 文件布局

根目录的 `docker-compose*.yml` 只是薄 `include` 包装：

- `docker-compose.yml` → `deploy/compose/demo.yml`
- `docker-compose.scale.yml` → `deploy/compose/scale.yml`
- `docker-compose.cluster.yml` → `deploy/compose/cluster.yml`
- `docker-compose.test.yml` → `deploy/compose/test.yml`

每个拓扑使用独立 Compose project：

| 拓扑    | Compose project     | 命令                                   |
| ------- | ------------------- | -------------------------------------- |
| Demo    | `nonoka-im-demo`    | `make demo`                            |
| Scale   | `nonoka-im-scale`   | `make demo-scale`                      |
| Cluster | `nonoka-im-cluster` | `make demo-cluster`                    |
| Test    | `nonoka-im-test`    | `make test-deps-up` / `test-deps-down` |

`include:` 会忽略被包含文件的 `name:`，所以 project name 同时写在 wrapper 和 topology 文件里。直接运行 `docker compose -f deploy/compose/demo.yml ...` 时，`.env` 从 `deploy/compose/` 读取；要使用仓库根 `.env`，请用根 wrapper 或 Makefile。

## 3. 启动顺序与迁移

每个应用栈先启动一次性 `migrate` service（`cmd/nonoka-migrate`），再启动 gateway 和 workers。应用容器设置 `DB_MIGRATE=off`；不要在应用启动时并发跑 goose / `CREATE INDEX CONCURRENTLY`。

- `kafka-init` 在 scale/cluster 栈创建 IM 和 agent topic；demo broker 允许自动建 topic，`msgworker`/`agent-worker` 启动时会校验 topic 名和分区数（`KAFKA_ENSURE_TOPICS`、`KAFKA_STRICT_PARTITIONS`）。
- OpenFGA auto-bootstrap 只用于开发。生产设置 `OPENFGA_STORE_ID` / `OPENFGA_MODEL_ID`，关闭 `OPENFGA_AUTO_BOOTSTRAP`。
- `make migrate` 只用于本地数据库；Compose 里以 `migrate` service 为准。
- 不要通过 PgBouncer 跑迁移；migration runner 需要 session-level advisory lock。

## 4. 端口与健康检查

| 进程                | 端点                                                                       |
| ------------------- | -------------------------------------------------------------------------- |
| `nonoka-im` gateway | HTTP `:8000`（`/healthz`、`/readyz`、`/metrics`、`/ws`），gRPC `:9002`     |
| `msgworker`         | probe `:18001` 默认；scale/perf `:9001`；`/healthz`、`/readyz`、`/metrics` |
| `agent-worker`      | health `:8090`、metrics `:8091`                                            |
| `bot-worker`        | health `:8092`、metrics `:8093`                                            |
| OpenFGA             | `:8080`，含 `/healthz`                                                     |
| Jaeger（demo）      | UI `:16686`，OTLP HTTP `:4318`                                             |

```bash
docker compose -f docker-compose.yml ps
docker compose -f docker-compose.yml logs --tail=200 msgworker
curl -fsS http://127.0.0.1:8000/healthz >/dev/null
docker compose -f docker-compose.yml exec msgworker wget -qO- http://127.0.0.1:18001/readyz
```

OpenFGA 的 distroless 镜像没有 shell/http client，所以 Compose 增加一次性 `openfga-ready` barrier 轮询 `/healthz`，应用服务等它退出后再启动。`make test-deps-up` 使用 `docker compose up --wait` + `openfga-ready-test`。

## 5. Docker 镜像

Dockerfile 默认命令只加载 `/data/conf/config.yaml`。Kratos file source 会合并目录中的每个文件，所以不要把整个 `configs/` 目录挂成 `/data/conf`，否则 `config.docker.yaml`、`config.scale.yaml` 等覆盖文件也会被读入。

```bash
docker build -t nonoka-im .
docker run --rm -p 8000:8000 -p 9002:9002 \
  -v "$(pwd)/configs/config.yaml:/data/conf/config.yaml:ro" \
  nonoka-im
```

上面的配置指向宿主机 `127.0.0.1` 上的基础设施；运行容器时需要改成容器可达地址。完整 demo/scale 用 `make demo` / `make demo-scale`，Compose 会显式传入 `-conf /data/conf/config.docker.yaml` 等单文件路径。

## 6. 多 Gateway

1. 每个节点 `node_id` 唯一（默认 hostname，或 `-node-id`/`GATEWAY_NODE_ID`）。
2. Redis 心跳是主发现路径；`dispatch.gateways` 静态列表是 Redis 无 alive node 时的 fallback，不再只是“二选一”。
3. 动态 node id 必须提供自己的 `GATEWAY_WS_ADDR` / `GATEWAY_GRPC_ADDR`；缺失时启动失败，避免静默广告 gateway-1 的地址。
4. 前端/SDK 调用 `/v1/dispatch/gateway` 获取 `gatewayUrl` + 去重后的 `gatewayUrls`；SDK 和 Web 客户端会在候选列表内轮换。
5. MsgWorker 配置 `GATEWAY_GRPC_ADDR` 指向可用 gateway gRPC 地址；生产用 headless Service/per-pod 地址，不要把会话路由假设成 ClusterIP 负载均衡。
6. 所有 gateway 共享 `INTERNAL_PUSH_TOKEN`；PushService fail closed。

## 7. 水平扩展

- 一键 scale 栈：`make demo-scale`（2 gateway + N msgworker + 3 节点 Mongo RS + nginx）。
- `msgworker.consumer_workers`、`consumer_inflight_per_worker`、`group_fanout_lanes`、`group_fanout_min_users`、`conversation_workers` 控制持久化、群推送 lane 和 conversation 合并的并发；按 CPU/Mongo/PG 余量调整。
- 群消息推送使用 `CMD_NOTIFY_BATCH` / `CMD_ACK_BATCH`；1000 人群默认 4 条有序 lane。设计与容量结论见 [../design/hot-group-fanout.md](../design/hot-group-fanout.md)。
- Agent worker 可独立扩缩容；`agent-events` 分区数决定 consumer group 的并行上限，`run_workers`/`batch_run_workers` 决定单副本执行并发。
- 纯性能门禁用 `make demo-perf`，再用 `PROFILE=1 ./scripts/perf-gates.sh` 抓 pprof/cgroup；方法见 [../benchmarks/README.md](../benchmarks/README.md)。

## 8. Secrets 与生产检查

共享 secret：

- `INTERNAL_PUSH_TOKEN` — gateway 内部 PushService 认证。
- `AGENT_WORKER_JWT_SECRET`、`AGENT_SECRET_KEY`、`BOT_SECRET_KEY` — worker 签名/加密材料。
- `OPENFGA_API_URL`、`OPENFGA_STORE_ID`、`OPENFGA_MODEL_ID`、`OPENFGA_API_TOKEN`。
- 每个 `model_catalog.key_ref` 对应一个 provider key（例如 `DEEPSEEK_API_KEY`）；同一个 secret 必须到达 `agent-worker` 和 gateway admin UI。
- `AGENT_ADMIN_USER_IDS` — 逗号分隔平台管理员，启动时幂等写入 OpenFGA。
- `NONOKA_ENV=production` — gateway fail closed：已发布 demo JWT secret、弱 `INTERNAL_PUSH_TOKEN`/`AGENT_WORKER_JWT_SECRET`/`AGENT_SECRET_KEY`、空 allowed origins、未保护 pprof 都会拒绝启动。agent-worker / bot-worker / msgworker 也会拒绝各自 demo/弱 secret。

生产检查：

- [ ] 3+ Kafka broker、RF=3、`min.insync.replicas=2`。
- [ ] MongoDB replica set + 明确的 `write_concern`；不要用 `mongo-sharded.yml` 当生产拓扑。
- [ ] PostgreSQL PITR、连接预算、PgBouncer 配置。
- [ ] Redis `noeviction` 风格策略；消息正文不在 Redis。
- [ ] 所有进程 pool 总和低于 PostgreSQL `max_connections`。
- [ ] `/metrics`、`/healthz`、`/readyz`、Kafka lag、DLQ 已接入监控。
- [ ] 备份和恢复演练已做。

## 9. 验证

```bash
make compose-config
make k8s-lint            # chart 断言 + 所有 profile 的 lint/template
make k8s-chart-test      # 只跑 chart 断言，不需要集群
./scripts/k8s-plan-test.sh
make k8s-up              # 多节点 kind HA lab（需要 Docker）
make k8s-ha-drill        # PDB/drain/rollout/HPA/Ingress/NetworkPolicy/Agent drills
docker compose -f docker-compose.scale.yml config --quiet
docker compose -f docker-compose.scale.yml --profile pgbouncer config --quiet
docker compose -f deploy/compose/mongo-sharded.yml config --quiet
```

上线前确认：

- `docker compose ... ps` 所有依赖 healthy，`kafka-init` exit 0。
- `openfga-ready` / `openfga-ready-test` exit 0。
- msgworker `/healthz`、`/readyz` 绿色，consumer lag 稳定。
- PostgreSQL `pg_stat_activity` 低于预算，PgBouncer `SHOW POOLS` 无长期 `query_wait_time`。
- MongoDB `db.serverStatus().connections` 和 replica lag 正常。

更细的容量数字见 [capacity.md](capacity.md) 和 [pgbouncer-sizing.md](pgbouncer-sizing.md)。
