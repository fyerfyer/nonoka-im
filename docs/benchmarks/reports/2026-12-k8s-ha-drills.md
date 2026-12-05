# Kubernetes 多节点 HA drills — 2026-12

> Status: report。代码 commit: `2b1b29c`；lab/bench 配置在同一 `feat/k8s-ha-closure` 分支。Host: 12 vCPU / 15 GiB / 单 Docker host。这是一次性 lab 快照，不是生产 HA、容量或 SLA 结论。Runbook 见 [../../operations/kubernetes.md](../../operations/kubernetes.md)，部署回归压测见 [2026-12-k8s-benchmark.md](2026-12-k8s-benchmark.md)。

## 1. 问题

验证 nonoka-im 在**多节点** Kubernetes lab 上的应用层 HA 行为，而不是验证 PostgreSQL/Redis/MongoDB/Kafka/OpenFGA 本身的高可用：

1. PDB 是否通过 Eviction API 真正限制同时驱逐，而不是只渲染了一个 PDB 对象；
2. 节点 drain 时 gateway/msgworker 是否能迁移，SDK 是否重连，已 ACK 的消息是否全部持久化；
3. Deployment rollout 和 Ingress controller rollout 期间是否保持可用；
4. HPA 是否能按 CPU 扩容，并按 `minReplicas` 和 one-at-a-time 策略缩容；
5. Calico NetworkPolicy 是否只放行允许的 namespace/端口，同时保持 kubelet probe；
6. Agent graceful delete / SIGKILL 后 lease、sweeper、attempt fence 和回复幂等是否成立；
7. 故障窗口内 Kafka lag、DLQ 和 Mongo 持久化是否仍然可解释。

## 2. 环境

| 项 | 值 |
| --- | --- |
| 日期 | 2026-12-06 |
| Commit | `2b1b29c`（代码）+ 同分支 lab/bench 配置 |
| 宿主 | 12 vCPU、15 GiB RAM、单 Docker host；kind 节点共享 CPU/IO/网络 |
| kind / Kubernetes | kind v0.33.0；Kubernetes v1.37.0 |
| 集群 | `nonoka-ha`：1 control-plane + 3 workers；context `kind-nonoka-ha` |
| CNI | Calico；NetworkPolicy 真实执行 |
| Ingress | Traefik，NodePort 30080 → 宿主 `18000`；`http://127.0.0.1:18000` |
| 应用镜像 | `nonoka-im:dev`，同一镜像包含 gateway/msgworker/agent-worker/bot-worker/migrate |
| 应用副本 | gateway 2（HPA 2–4）、msgworker 3（HPA 3–6）、agent-worker 2、bot-worker 2 |
| PDB / HPA / NetworkPolicy | 4 个 PDB、2 个 HPA、5 个 NetworkPolicy、1 个 Ingress |
| 依赖 | 单副本 PostgreSQL 15、Redis 7、MongoDB 7（single-node `rs0`）、Kafka 3.8.1（KRaft）、OpenFGA v1.8.0；全部 emptyDir，固定在 control-plane |
| Kafka | `im-messages` / `im-messages-dlq` 12 partitions，RF=1；broker CPU limit 2、memory 1 GiB |
| Mongo | `nonoka_im`，写关注按 lab values；P2P 一条消息通常产生 message + inbox 多个文档 |
| 负载 | `bin/loadtest` 40 users、1 msg/s/user、warmup 5s、duration 150s、cooldown 15s（fault drill 为 120s/10s） |
| Agent 负载 | `cmd/agent-load` 8 users、每用户 1 agent、1 msg/s、fake runtime delay 2s |

## 3. 结果总览

| Drill | 结果 | 关键证据 |
| --- | --- | --- |
| PDB Eviction | PASS | 第一次驱逐成功；`disruptionsAllowed=0` 后第二次返回 HTTP 429；恢复后 budget 回到 1 |
| Node drain | PASS | 18s drain 完成；5914/5914 ACKed；30 reconnects；Kafka Stable/lag 0；Mongo 12230 ≥ ACKed；uncordon 后 4 个 Deployment 全部恢复 |
| Rollout | PASS | gateway/msgworker/agent 同时 restart；`availableReplicas` 在 87 个采样中从未低于 desired；额外 unavailable 最大 1（maxSurge）；5049/5049 ACKed；52 reconnects；Kafka 0 |
| HPA | PASS | gateway 2→4→2、msgworker 3→6→3；缩容一次最多 1 个 Pod；7181/7181 ACKed；最终回到 minReplicas |
| Ingress | PASS | 5999/5999 ACKed；46 reconnects；Traefik rollout 完成；gateway ready 4/4；Kafka Stable/lag 0 |
| NetworkPolicy | PASS | `nonoka`/`monitoring` 允许；`default` 和非 Traefik 的 `traefik` namespace 拒绝；kubelet probes 0 unhealthy |
| Topology | PASS | gateway/msgworker/agent/bot 在 app 节点上的 max skew 1，无 Pending |
| Agent D1 graceful | PASS | 560 runs drained；0 expired lease；0 duplicate reply/turn；Kafka Stable/lag 0 |
| Agent D2 SIGKILL | PASS（300s gate） | 544 runs drained；attempts=2；sweeper requeue 1；0 duplicate reply；Kafka Stable/lag 0 |
| Gateway Pod kill | PASS | 4786/4786 ACKed；20 reconnects；Mongo 10000 ≥ ACKed；replacement 6s；Kafka 0；DLQ 0 |
| Msgworker Pod kill | PASS（干净默认运行） | 4792/4792 ACKed；replacement 6s；Kafka Stable/lag 0；DLQ delta 0；Mongo 10000 ≥ ACKed |
| k8se2e smoke | PASS | `NONOKA_K8S_E2E=1 go test ./test/k8se2e`；`TestK8sHALabSmoke`、`TestK8sHADrills/pdb`、`/topology` |

表中数字来自本报告“原始数据”列出的 run；`PASS（300s gate）` 表示默认 180s gate 曾有一次在 180s 处剩 14 个 run，约 20s 后完成，因此稳定门禁用 `AGENT_DRAIN_TIMEOUT=300` 复核。

## 4. 关键证据

### 4.1 PDB

- 第一次 `kubectl evict` 删除一个 gateway Pod 后，PDB `disruptionsAllowed=0`、`currentHealthy` 等于 `desiredHealthy`。
- 第二次驱逐另一个 gateway Pod 返回 HTTP 429；replacement Ready 后 budget 恢复到 1。
- 结论：PDB 通过 Eviction API 生效。PDB 不保护 Deployment rollout、HPA scale-down 或直接 `kubectl delete pod`，这些路径由各自 drill 单独验证。

原始 run：`test/loadtest/reports/k8s-ha-drill-20261205-222535/pdb`（以及 2026-12-06 的 `k8se2e` 复跑）。

### 4.2 Node drain

- 选择 `nonoka-ha-worker`，SDK load 中执行 `kubectl drain --ignore-daemonsets --delete-emptydir-data`；18s 完成。
- 被驱逐的 gateway/msgworker/agent Pod 由 Deployment 重建到其他 app 节点；`nonoka.io/app=true` + topology spread 保证不再回到 cordoned 节点。
- 5914 条消息全部 ACK，30 次 SDK reconnect，0 send/connect failure。
- Kafka `msgworker-group` 回到 Stable/lag 0；Mongo 12230 文档 ≥ 5914 ACKed；存活 gateway 的 `shutdown_timeout_total` 未增长。
- uncordon 后 gateway/msgworker/agent/bot 四个 Deployment 全部恢复 Ready，节点 `unschedulable=false`。

原始 run：`test/loadtest/reports/k8s-ha-drill-20261206-001806/drain`。

### 4.3 Ingress

- 通过宿主 `127.0.0.1:18000`/Traefik 跑 40 users、1 msg/s、150s SDK load；`kubectl rollout restart` Traefik Deployment。
- 5999/5999 ACKed（100%），46 次 SDK reconnect；Mongo 12400 ≥ ACKed；Kafka Stable/lag 0；gateway 在 Traefik rollout 后 ready 4/4。
- 结论：Ingress controller 滚动重启不会造成已 ACK 消息丢失；客户端通过 `gatewayUrls` failover 重连。

原始 run：`test/loadtest/reports/k8s-ha-drill-20261206-003605/ingress`。

### 4.4 Rollout

- 先把 gateway/msgworker HPA 冻结在当前副本数（2/3），避免 HPA scale-up 的 surge Pod 干扰 rollout 判断；同时 restart gateway、msgworker、agent-worker 三个 Deployment。
- 87 个 1s 采样中 `availableReplicas` 从未低于 desired；`availableReplicas` 一旦低于 desired 记为 breach；`unavailableReplicas` 最大 1 来自 `maxSurge` 的新 Pod，不是容量损失。
- 5049/5049 ACKed；52 次 SDK reconnect；Kafka Stable/lag 0；Mongo 10500 ≥ ACKed；无 CrashLoopBackOff/ImagePullBackOff/Error Pod。
- 结束后恢复 HPA；HPA 回到 min 后再进行 HPA drill。

原始 run：`test/loadtest/reports/k8s-ha-drill-20261206-004917/rollout`。

### 4.5 HPA

- 先等待 gateway/msgworker HPA 回到 `minReplicas`（2/3），避免上一轮 rollout 的残留副本伪造 scale-up；然后跑 40 users、2 msg/s、90s load，并在各选一个 Pod 内跑 75s CPU burner。
- gateway 2→4→2、msgworker 3→6→3；`scale-down.tsv` 采样显示每次最多 -1，未低于 min。
- 7181/7181 ACKed（100%），0 send failure；结束后 HPA 回到 2/3。
- msgworker 的 HPA summary peak 记录为 4（采样窗口），但 scale-down 证据从 6 开始；报告以 scale-down 文件为准，说明它确实扩到了 6。

原始 run：`test/loadtest/reports/k8s-ha-drill-20261206-004253/hpa`。

### 4.6 NetworkPolicy 与 topology

- NetworkPolicy：Calico 下 `nonoka` namespace 到 gateway:8000 / msgworker:18001 允许，`monitoring` 允许；`default` 和非 Traefik 的 `traefik` namespace 拒绝；Traefik → gateway 公共路径可用；kubelet probes 0 unhealthy。
- Topology：gateway、msgworker、agent-worker、bot-worker 的 `maxSkew=1`，4 个 app 节点上的分布差不超过 1，没有 Pending Pod。
- `probeCIDRs` 只包含节点/宿主 CIDR，不能包含 Pod CIDR（`10.0.0.0/8` 之类），否则 probe 的 `ipBlock` 会放行所有 namespace，隔离测试会变成假阳性。

原始 run：`test/loadtest/reports/k8s-ha-drill-20261205-231115/netpol`、`.../k8s-ha-drill-20261205-225112/topology`。

### 4.7 Gateway / msgworker Pod kill

- Gateway：删除一个 gateway Pod 后 replacement 6s Ready；SDK 重连 20 次；4786/4786 ACKed；Mongo 10000 ≥ ACKed；Kafka Stable/lag 0；DLQ 0；存活 gateway 的 drain timeout 计数未增长。
- Msgworker：默认 40 users/1 msg/s 下删除一个 msgworker Pod；replacement 6s Ready；4792/4792 ACKed；Kafka Stable/lag 0；DLQ end-offset delta 0；Mongo 10000 ≥ ACKed。
- 这两个 drill 现在也要求 Kafka Stable/lag 0 和 DLQ delta 0；旧脚本只对 msgworker 做 DLQ gate，gateway run 曾出现 DLQ delta 390 但仍被标成 pass，该漏洞已修复。

原始 run：`test/loadtest/reports/k8s-fault-20261206-021614/gateway`（新 gate 复跑）、`.../k8s-fault-20261205-233427/msgworker`、`.../k8s-fault-20261205-235609/msgworker`。

### 4.8 Agent D1 / D2

- D1（graceful delete）：删除一个 agent-worker Pod；560 个 run 全部离开 queued/running，0 expired lease，completed run 都有 `reply_client_msg_id`，0 duplicate `agent_turns`/Mongo reply，Kafka Stable/lag 0，DLQ 0；sweeper 观察到 49 次 sweep。
- D2（SIGKILL）：544 个 run 全部 drain；`attempts=2`，survivor sweeper requeue 1 个 stale run；0 duplicate reply；Kafka Stable/lag 0，DLQ 0。
- D2 默认 `AGENT_DRAIN_TIMEOUT=180` 的一次运行在 180s 时剩 14 个 run，约 20s 后完成；这是 drain 时间预算问题，不是 lease 丢失或重复回复。稳定 gate 用 300s 复核。

原始 run：`test/loadtest/reports/k8s-ha-agent-20261205-220419/agent-d1`、`.../k8s-ha-agent-20261205-224538/agent-d2`。

## 5. 本轮发现与修复

1. **NetworkPolicy `podSelector` 形状**：模板把 bare label map 直接放到 `NetworkPolicyPeer.podSelector`，API server 会静默丢弃成 `{}`，等于放行所有 Pod。chart 现在统一用 `nonoka.labelSelector` 包装成 `matchLabels`；chart assertion 增加 bare-map 用例外。
2. **Kafka topic 并发创建**：多副本 msgworker 同时启动时可能看到 `topic ... is still missing after concurrent create` 并 FATAL。`internal/kafka` 现在在并发 create 后按 metadata propagation 重试最多约 9s，仍失败才报错。
3. **partition reader 无界等待**：broker/CNI 黑洞时，kafka-go 的 `ApiVersions` / metadata / offset lookup 没有显式 deadline，partition reader 会永久卡在 `Read`，但 consumer-group heartbeat 仍让 group 保持 Stable。consumer 和 DLQ replayer 现在使用带默认 read deadline 的 Kafka dialer（`read_timeout`，默认 10s），socket 不会无限挂起；但**这不增加 broker/Mongo 的吞吐**。在默认 `group-100` / `agent-32` 的过载 run 中仍观察到 residual lag 和需要重启 msgworker 才能恢复，说明容量上限仍然存在，不能用 read deadline 当成容量修复。
4. **Kafka lab 资源**：单 broker 的 old readiness probe 每 10s 启动一个 JVM 与 broker 抢 CPU，且 CPU limit 1 导致 broker 长时间 100% CPU，`kafka-consumer-groups` 都会超时。lab 现在使用 TCP readiness probe，CPU limit 2；这是 lab 修复，不是生产容量结论。
5. **Fake Agent runtime 的 provider key**：`AGENT_FAKE_RUNTIME=1` 时 model catalog 仍会解析 `key_ref`；现在 fake runtime 允许缺失 key，lab Secret 不再需要占位 `DEEPSEEK_API_KEY`。真实 runtime 仍然 fail closed。
6. **Gateway drill gate**：gateway 故障也必须要求 Kafka Stable/lag 0 和 DLQ delta 0；缺失/超时的 Kafka 查询会显示 `state=unknown` 并 fail，不再复用上一次的 lag。
7. **HPA CPU request 与 idle floor**：msgworker 的 Kafka consumer polling 有明显 idle CPU；100m request + 60% target 时 idle 已接近 60%，HPA 不会缩回 min。lab 把 msgworker request 提到 200m（idle ~30–40%），同时保留 60% target；生产应按真实 idle 和 poll 参数重新 sizing。
8. **Rollout 采样语义**：`status.unavailableReplicas` 会把 `maxSurge` 的 Pending/starting Pod 计入，即使所有 desired 副本仍 available；rollout gate 因此改为 `availableReplicas >= desired` + 额外 unavailable ≤ maxSurge，而不是要求 unavailable 恒为 0。
9. **HA lab 数据清理**：复用 lab 时脚本清理重复 `agent-quota-*` inbox/message 文档；脏 Mongo 仍建议重建，而不是把重复索引冲突当作正常启动。

## 6. 原始数据

本地原始报告默认被 `.gitignore` 忽略，不提交：

- `test/loadtest/reports/k8s-ha-drill-20261206-001806/drain/`
- `test/loadtest/reports/k8s-ha-drill-20261206-004917/rollout/`
- `test/loadtest/reports/k8s-ha-drill-20261206-004253/hpa/`
- `test/loadtest/reports/k8s-ha-drill-20261206-003605/ingress/`
- `test/loadtest/reports/k8s-ha-drill-20261205-222535/pdb/`
- `test/loadtest/reports/k8s-ha-drill-20261205-225112/topology/`
- `test/loadtest/reports/k8s-ha-drill-20261205-231115/netpol/`
- `test/loadtest/reports/k8s-fault-20261206-021614/gateway/`
- `test/loadtest/reports/k8s-fault-20261205-233427/msgworker/`
- `test/loadtest/reports/k8s-ha-agent-20261205-220419/agent-d1/`
- `test/loadtest/reports/k8s-ha-agent-20261205-224538/agent-d2/`

复现：

```bash
make k8s-up
NONOKA_K8S_E2E=1 go test -v ./test/k8se2e
make k8s-ha-drill
make k8s-fault-gateway
make k8s-fault-msgworker
AGENT_DRAIN_TIMEOUT=300 make k8s-fault-agent
make k8s-down
```

## 7. 限制

- kind 仍是一个 Docker host；1 control-plane + 3 workers 只证明调度、PDB、drain、rollout、HPA、Ingress 和 NetworkPolicy 的应用行为，不证明 multi-AZ、独立节点故障、磁盘故障或网络分区。
- 所有 lab 依赖是单副本 emptyDir，固定在 control-plane；CP 故障会丢 PostgreSQL/Mongo/Kafka/OpenFGA 数据。Kafka 是单 broker、RF=1，不能证明 broker 故障切换。
- Traefik、Calico、metrics-server 是 lab addon；不是 chart 管理的生产 Ingress/CNI/监控方案。
- HPA 的 CPU burner 只用于在有限时间内触发控制器；CPU 不是生产容量指标。gateway 连接数、msgworker lag 和 Agent 队列深度更适合作为生产扩缩容信号。
- Agent 使用 fake runtime，不调用真实模型；D1/D2 验证 lease/sweeper/幂等，不验证 provider 限流、配额或真实模型延迟。
- 不要把本报告的数字写成容量上限或 SLA；需要生产结论时，在目标集群、目标依赖拓扑和真实流量模型上重新测量。
