# Kubernetes app-HA fault drills — 2026-12

> Status: report。这是一次性快照，不代表生产容量或生产 HA 结论。Runbook 见 [../../operations/kubernetes.md](../../operations/kubernetes.md)。

## 1. 问题

验证 nonoka-im 在 Kubernetes 上的应用层故障切换，而不是数据库/Kafka 的高可用：

1. 删除一个 gateway Pod 后，SDK 客户端是否能重连到另一个 gateway，已 ACK 的消息是否全部持久化；
2. 删除一个 msgworker Pod 后，Kafka consumer group 是否能恢复 Stable、lag 回到 0，且不产生 DLQ；
3. 浏览器客户端在 gateway Pod 被删除后是否能重连并继续发消息。

## 2. 环境

- 时间：2026-12-04。
- 代码：`feat/k8s-ha`，运行 commit `711e08e` 加上同一分支的 chart/lab 修复。
- 集群：kind v0.33.0，单节点 Kubernetes v1.37，NodePort 30080 → 宿主 18000。
- 应用：Helm chart `deploy/helm/nonoka-im` + `values-kind.yaml`；gateway 2、msgworker 2、agent-worker 1、bot-worker 1。
- 依赖：单节点 PostgreSQL 15、Redis 7、MongoDB 7 single-node `rs0`、Kafka 3.8.1 single-node KRaft、OpenFGA v1.8.0 memory；全部 emptyDir、单副本、明文。
- Kafka：`im-messages` / `im-messages-dlq` 12 partitions，RF=1，`min.insync.replicas=1`。
- 负载：`bin/loadtest -mode sdk`，40 users，1 msg/s/user，warmup 5s，duration 120s，cooldown 10s；故障在开始后约 30s 注入。
- 浏览器：本地 Next.js dev server 指向 `http://127.0.0.1:18000`，使用真实 Chrome（browse extension）。

## 3. Gateway Pod kill

删除的 Pod：`nonoka-nonoka-im-gateway-56854fdf7-4gngg`；替换 Pod 13s 后 Ready。

| 指标                                         |                结果 |
| -------------------------------------------- | ------------------: |
| Sent / ACKed                                 | 4609 / 4609（100%） |
| SDK reconnects                               |                  20 |
| Send failures                                |                   1 |
| Mongo docs since start                       |  9626（ACKed=4609） |
| Kafka lag after                              |                   0 |
| Consumer group state                         |              Stable |
| DLQ end-offset delta                         |                   0 |
| `nonoka_gateway_shutdown_timeout_total` 增长 |      无（存活 Pod） |

判定：pass。删除瞬间有 1 次发送失败；SDK 后续重连并继续发送，所有 4609 条被 ACK 的消息都能在 MongoDB 找到。P2P 一条消息会写 message + inbox，所以 Mongo 文档数高于 ACKed 是预期行为。

Harness note：第一次 gateway drill 使用了旧的 `bin/loadtest`，没有包含新的 `OnReconnect` hook，所以报告 `reconnects=0`；`scripts/k8s-fault.sh` 现在每次运行都会重新 `go build` loadtest。上表是修复后重跑的结果。

## 4. Msgworker Pod kill

删除的 Pod：`nonoka-nonoka-im-msgworker-5cbb6d7446-96m77`；替换 Pod 6s 后 Ready。

| 指标                   |                    结果 |
| ---------------------- | ----------------------: |
| Sent / ACKed           |     4763 / 4763（100%） |
| SDK reconnects         | 0（故障不涉及 WS 连接） |
| Send failures          |                       0 |
| Mongo docs since start |      9928（ACKed=4763） |
| Kafka lag after        |                       0 |
| Consumer group state   |                  Stable |
| DLQ end-offset delta   |                       0 |

判定：pass。Kafka rebalance 后 lag 回到 0，没有 DLQ；已 ACK 的消息全部持久化。

## 5. 浏览器重连

浏览器流程：

1. 登录预创建用户 `k8s_alice_*`；
2. 创建与 `k8s_bob_*` 的 P2P 对话；
3. 在页面发送 `hello from kubernetes browser smoke`；
4. 用 bob 的 token 通过 HTTP 发送 `reply from bob via HTTP`，页面实时显示；
5. 运行 gateway drill 删除一个 gateway Pod，页面短暂显示 `Reconnecting...`，随后输入框恢复可用；
6. 故障后再发送 `post-fault message after gateway pod kill`，消息正常出现在对话中。

这验证了浏览器端在 NodePort + 多 gateway 下的 WebSocket 重连和后端持久化路径与 SDK 一致。

## 6. 原始数据

原始 run 为本地证据，不随仓库提交；curated 结果见本文。当时的本地目录（`.gitignore` 忽略）：

- `test/loadtest/reports/k8s-fault-20261204-210207/` — gateway drill（`summary.json`、`gateway.json`、`loadtest.log`、`metrics/`）；
- `test/loadtest/reports/k8s-fault-20261204-210525/` — msgworker drill（同上）。

复现：

```bash
make k8s-kind-up
make k8s-fault-gateway
make k8s-fault-msgworker
make k8s-kind-down
```

## 7. 限制

- kind 单节点、单 Kafka broker、单 MongoDB、单 Redis、单 OpenFGA；没有 multi-AZ、节点故障、磁盘故障或网络分区证明。
- 依赖全部使用 emptyDir 和明文；Pod 重建会丢数据，Kafka/Redis 的 TLS/SASL 未验证。
- `values-ha.yaml` 的 PDB/HPA/Ingress/NetworkPolicy 只做了 Helm lint/template 和 Kubernetes API server dry-run；本报告没有在真实多节点集群上执行节点 drain、HPA scale-down 或 Ingress 故障演练。
- Gateway 删除是 `kubectl delete pod`（直接删除，不受 PDB 保护）；这不是 Deployment rollout 或节点 drain 的替代验证。
- 这些结果是应用层 HA lab 证据，不是生产平台或容量声明。
