# Compose 拓扑文件地图

这个目录保存 Nonoka IM 的 Compose 拓扑和 lab 指南。通用部署、容量、观测和保留期文档在 [`docs/operations/`](../../docs/operations/)。

> 这些 Compose 文件是开发 / lab 参考，不是生产编排。生产应把同样的拓扑翻译成 Kubernetes、Nomad 或云托管服务。

## 文件布局

| 文件 | 用途 |
| --- | --- |
| `demo.yml` | 最小单机 demo：1 gateway、1 msgworker、1 agent/bot worker、单节点 MongoDB replica set |
| `scale.yml` | Scale demo：nginx → 2 gateways、N msgworkers、3 节点 MongoDB RS、显式 Kafka topics、可选 PgBouncer |
| `cluster.yml` | Redis Cluster benchmark：3 节点 MongoDB RS、3 msgworkers；见 [CLUSTER_BENCH.md](CLUSTER_BENCH.md) |
| `test.yml` | 集成测试依赖：PostgreSQL、OpenFGA、Redis、MongoDB、Meilisearch、KRaft Kafka |
| `kafka-ha.yml` | 独立 3-broker KRaft Kafka lab（RF=3、min ISR=2），不 included 到 app 拓扑；见 [KAFKA_HA.md](KAFKA_HA.md) |
| `base/infra-single.yml` | `demo.yml` 的单机基础设施 include fragment |
| `base/infra-scale.yml` | `scale.yml` 的 replica-set 基础设施 include fragment |
| `base/app-env.yml` | app 进程共享环境变量的 `extends` fragment |
| `../../docker-compose.yml` | `demo.yml` 的薄 `include:` wrapper；`make demo` 入口 |
| `../../docker-compose.scale.yml` | `scale.yml` 的 wrapper；`make demo-scale` 入口 |
| `../../docker-compose.cluster.yml` | `cluster.yml` 的 wrapper；`make demo-cluster` 入口 |
| `../../docker-compose.test.yml` | `test.yml` 的 wrapper；`make test-deps-*` 入口 |
| `kafka/init-topics.sh` | 幂等创建 topic 的脚本（partitions、RF、min ISR） |
| `pgbouncer/pgbouncer.ini` | transaction pooling 参考配置 |
| `postgres/postgresql.conf` | 4 vCPU / 16 GB PostgreSQL 调优清单 |
| `postgres-ha.md` | PostgreSQL HA / PgBouncer lab 指南 |
| `KAFKA_HA.md` | 3-broker Kafka HA / fault drill 指南 |
| `CLUSTER_BENCH.md` | Redis Cluster benchmark 指南 |
| `mongo-sharded.yml` | dev-only sharded MongoDB（1 config server + 2 single-node shards + mongos），不是 HA |
| `redis-sentinel.yml` + `redis/sentinel.conf` | Redis master/replica + 3 sentinels 的开发参考 |
| `mongo/sharded-init.sh` | 初始化 dev sharded cluster |
| `.env.example` | 可覆盖的 Compose 变量 |

## 拓扑选择

| 拓扑    | Compose project     | 命令                | 适用                                            |
| ------- | ------------------- | ------------------- | ----------------------------------------------- |
| Demo    | `nonoka-im-demo`    | `make demo`         | 本地功能开发/演示                               |
| Scale   | `nonoka-im-scale`   | `make demo-scale`   | 多 gateway、Kafka rebalance、fan-out            |
| Perf    | `nonoka-im-scale`   | `make demo-perf`    | 可重复性能 gate，无 web/agent/bot/search/Jaeger |
| Cluster | `nonoka-im-cluster` | `make demo-cluster` | Redis Cluster benchmark                         |
| Test    | `nonoka-im-test`    | `make test-deps-up` | 集成测试依赖                                    |

根目录 wrapper 只固定 project name 并 `include:` 真正的 topology。`include:` 会忽略被包含文件的 `name:`，所以 project name 同时写在 wrapper 和 topology 文件里。

直接运行 `docker compose -f deploy/compose/demo.yml ...` 时，`.env` 从 `deploy/compose/` 读取；要用仓库根 `.env`，请用根 wrapper 或 Makefile。

## 常用命令

```bash
make demo
make demo-scale
MSG_WORKERS=6 AGENT_WORKER_REPLICAS=2 make demo-scale
make demo-perf
make demo-cluster
make demo-down

docker compose -f docker-compose.yml ps
docker compose -f docker-compose.yml logs -f nonoka-im msgworker agent-worker bot-worker
```

切换 demo/scale/cluster 前先 `make demo-down`，它们共享部分宿主端口。

## 验证

```bash
make compose-config
docker compose -f docker-compose.scale.yml config --quiet
docker compose -f docker-compose.scale.yml --profile pgbouncer config --quiet
docker compose -f deploy/compose/mongo-sharded.yml config --quiet
```

`make compose-config` 会验证四个 root wrapper + `demo/scale/cluster/test/kafka-ha/redis-sentinel/mongo-sharded`，以及 pgbouncer profile。

## 更多文档

- 部署、端口、迁移、secrets、生产检查：[`docs/operations/deployment.md`](../../docs/operations/deployment.md)
- Kubernetes/Helm 与 kind app-HA lab：[`docs/operations/kubernetes.md`](../../docs/operations/kubernetes.md)
- 容量与连接预算：[`docs/operations/capacity.md`](../../docs/operations/capacity.md)、[`docs/operations/pgbouncer-sizing.md`](../../docs/operations/pgbouncer-sizing.md)
- 观测与排障：[`docs/operations/observability.md`](../../docs/operations/observability.md)、[`docs/operations/troubleshooting.md`](../../docs/operations/troubleshooting.md)
- 性能 gate：[`docs/benchmarks/perf-gates.md`](../../docs/benchmarks/perf-gates.md)
- Kafka HA / PostgreSQL HA / Cluster lab：[KAFKA_HA.md](KAFKA_HA.md)、[postgres-ha.md](postgres-ha.md)、[CLUSTER_BENCH.md](CLUSTER_BENCH.md)
