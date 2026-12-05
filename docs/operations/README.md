# 运维

这里是从“能跑”到“能稳定运行”的文档。部署前至少读 [deployment.md](deployment.md) 和 [observability.md](observability.md)；做容量规划时读 [capacity.md](capacity.md)。

| 文档                                       | 内容                                                        |
| ------------------------------------------ | ----------------------------------------------------------- |
| [deployment.md](deployment.md)             | demo/scale/perf/cluster 拓扑、端口、迁移、secrets、生产检查 |
| [kubernetes.md](kubernetes.md)             | Helm chart profiles、多节点 kind HA lab、PDB/drain/rollout/HPA/Ingress/NetworkPolicy、gateway/msgworker/agent drill |
| [observability.md](observability.md)       | health/ready、metrics、OTLP/Jaeger、告警、pprof、日志       |
| [capacity.md](capacity.md)                 | Kafka、MongoDB、PostgreSQL、Redis 容量与扩缩容旋钮          |
| [pgbouncer-sizing.md](pgbouncer-sizing.md) | PostgreSQL 连接预算与 PgBouncer 公式                        |
| [retention.md](retention.md)               | IM / Agent / Audit 保留期、备份、归档                       |
| [release.md](release.md)                   | 发布前检查清单                                              |
| [troubleshooting.md](troubleshooting.md)   | 常见启动、连接、Kafka、MongoDB、Agent、Search 问题          |

相关 lab 指南：

- [kubernetes.md](kubernetes.md) — Helm chart profiles、多节点 kind HA lab、PDB/drain/rollout/HPA/Ingress/NetworkPolicy、gateway/msgworker/agent fault drill。
- [deploy/compose/KAFKA_HA.md](../../deploy/compose/KAFKA_HA.md) — 3-broker Kafka HA / fault drill。
- [deploy/compose/postgres-ha.md](../../deploy/compose/postgres-ha.md) — PostgreSQL HA / PgBouncer。
- [deploy/compose/CLUSTER_BENCH.md](../../deploy/compose/CLUSTER_BENCH.md) — Redis Cluster benchmark。
- [benchmarks/k8s-benchmark.md](../benchmarks/k8s-benchmark.md) — Kubernetes 部署回归压测方法（不是生产容量）。

## 最小上线检查

- [ ] `NONOKA_ENV=production`，所有 demo/弱 secret 已替换。
- [ ] OpenFGA 固定 `STORE_ID` / `MODEL_ID`，关闭 auto-bootstrap。
- [ ] `gateway.allowed_origins` 非空；pprof 有 token 或 disabled。
- [ ] PostgreSQL / PgBouncer 连接预算覆盖所有进程 pool。
- [ ] Kafka 3+ broker、RF=3、`min.insync.replicas=2`。
- [ ] MongoDB replica set + 明确的 write concern。
- [ ] Redis `noeviction` 风格策略；消息正文不在 Redis。
- [ ] `/healthz`、`/readyz`、`/metrics` 已接入监控和告警。
- [ ] Kubernetes 使用 Helm chart + `existingSecret`；迁移 hook 先于应用 rollout，PDB/HPA/排空窗口已按 [kubernetes.md](kubernetes.md) 验证。
- [ ] 备份、保留期和恢复演练已确认。
