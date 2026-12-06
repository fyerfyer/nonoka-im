# Perf gates 实测结果 — 2026-11 / 2026-12

> Status: report。这是一次性快照，不代表当前代码的容量。runbook 见 [../perf-gates.md](../perf-gates.md)。

## 1. 2026-12-01 reference run（12 vCPU host）

环境：`config.scale.yaml`（search enabled，2 gateways，3 msgworkers，nginx，12 Kafka partitions，`acks=all`，MongoDB 3-node majority），1000 users，8 shards。本地 raw run（不提交）：`test/loadtest/reports/perf-gates-20261201-002136/`。

| Scenario | Offered msg/s | Expected push/s | Gateway push/s | Sent | Publish ACK % | Push P99 | ACK P99 | Receipt P99 | Drops | DLQ | Lag after | Status |
| --- | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --- |
| `ack-50k` | 50 | 50000 | 58450 | 1500 | 100% | 691 ms | 664 ms | 820 ms | 0/0/0 | 0 | 0 | pass |
| `ack-100k` | 100 | 100000 | 116897 | 3000 | 100% | 1059 ms | 860 ms | 1185 ms | 0/0/0 | 0 | 0 | pass |

Cgroup snapshots：gateway 和 hot msgworker 0 throttled periods；Kafka 141 periods / 13.4s；nginx（1 CPU）809 periods / 112.8s。下一项 headroom 是 nginx/LB，不是 Go 服务。这些是单宿主 lab 数字，不是生产 SLA。

## 2. 2026-12-03 revalidation（12 vCPU host）

相同 `config.scale.yaml` profile（2 gateways、3 msgworkers、12 Kafka partitions、3-node MongoDB majority），1000 users，8 shards，120s measured window，无 CPU profiling。本地 raw run（不提交）：`test/loadtest/reports/perf-gates-20261203-153404/`。

| Scenario   |  Sent | Gateway push/s | ACK ratio | Drops | DLQ | Lag after | Status |
| ---------- | ----: | -------------: | --------: | ----: | --: | --------: | ------ |
| `ack-50k`  |  6000 |          54275 |      100% | 0/0/0 |   0 |         0 | pass   |
| `ack-100k` | 12000 |         108060 |   99.483% | 0/0/0 |   0 |         0 | pass   |

这次 revalidation 在 JWT/retention/CI 改动后确认当前 release。没有抓 P99/cgroup；2026-12-01 仍是这些数据的来源。`ack-100k` 的 client ACK ratio 高于 99% gate 但低于 100%；load generator cooldown drain 和 gate tolerance 记录在 scenario `summary.json`。

## 3. Post-hardening smoke（2026-12-03）

gateway admission/ACK 改动后，用 `DURATION=30s WARMUP=5s COOLDOWN=10s SCENARIOS=ack-50k` 在 `config.perf.yaml` 上跑短 smoke（2 gateways、3 msgworkers、1000 users、8 shards）。本地 raw run（不提交）：`test/loadtest/reports/perf-gates-20261203-195022/`。

| Scenario  | Sent | Gateway push/s | ACK ratio | Drops | DLQ | Lag after | Status |
| --------- | ---: | -------------: | --------: | ----- | --- | --------: | ------ |
| `ack-50k` | 1500 |         58,417 |      100% | 0/0/0 | 0   |         0 | pass   |

这是 30s smoke，用于检查 receipt/admission limit 是否有回归，不替代完整 reference run。

## 4. Post-P0 hardening smoke（2026-12-03 23:22 UTC）

durable sequencing、ACK-by-topic-seq、queue-budget 和 Agent lifecycle 改动后，lean stack 用 `DURATION=30s WARMUP=5s COOLDOWN=5s SCENARIOS=ack-50k` 加一个短 P2P baseline（300 users @1 msg/s/user，20s，3s cooldown）。本地 raw run（不提交）：`test/loadtest/reports/perf-gates-20261203-232200/`。

| Scenario                       | Offered/s | Gateway push/s |              ACK | Drops / DLQ | Lag |
| ------------------------------ | --------: | -------------: | ---------------: | ----------- | --: |
| `ack-50k`（1000-member group） |    50,000 |         58,450 |             100% | 0 / 0       |   0 |
| P2P 300 users                  | 300 msg/s |   2 pushes/msg | 100% after drain | 0 / 0       |   0 |

同 run P2P latency：ACK P99 23.2 ms，push P99 178.8 ms，receipt P99 190.9 ms。这是本地 lab smoke，不是容量声明或 SLA；P2P 数字确认 per-message Mongo sequence allocation 在这个 offered rate 下没有明显回归。

## 5. Final release revalidation（2026-12-04）

所有 audit fixes（包括 agent/bot group-read wiring）后的 30s final release revalidation：1000-member `ack-50k` 通过，100% publish ACK，1,753,500 fan-out pushes，zero drops/DLQ/lag。本地 raw run（不提交）：`test/loadtest/reports/perf-gates-20261204-091434/`。这是 smoke/回归检查，不是容量 run。

## 6. 2026-11-30 baseline（scale stack，production durability）

环境：单 12 vCPU / 15 GiB host，scale stack：nginx `:18000`、2 gateways、3 msgworkers、3-node MongoDB `rs0` + `write_concern: majority`、PostgreSQL、OpenFGA、Meilisearch、Kafka（12 partitions、单 broker、`acks=all`）。Load generator 与 server 共享宿主。这是 production-durability 拓扑，不是早期 `w1`/`acks=one` ceiling run。

| Scenario | Offered | Sent | Publish ACK | Send receipts | Push P99 | Result |
| --- | --: | --: | --: | --: | --: | --- |
| Group 100 × 1 msg/s, auto-ACK（~10k push/s） | 100 msg/s | 3000/3000 | 3000 (100%) | 3000 (100%) | 652 ms | **pass** |
| Group 1000 × 0.05 msg/s, auto-ACK（~50k push/s） | 50 msg/s | 3000/3000 | 49.2% | 62.9% | 43.0 s | **fail** |
| Group 1000 × 0.1 msg/s, no auto-ACK（target 100k push/s） | 100 msg/s | 12000/12000 | 0% in window | 22.4% | 117 s | **fail** |

所有 run 都是 zero gateway push/control/receipt drops、zero msgworker push drops/DLQ；Kafka lag drain 后回到 0。失败是 backlog/latency，不是静默丢失。

1000 人群的 observed bottleneck：

- msgworker 在 120s 窗口内消费 12,000 中的 8,447（~70 msg/s），生成器 offered 100 msg/s。
- 1000-member topic 的 conversation summary flush 平均 ~309 ms per 1000-row flush；coalescer 与 persistence/push dispatch 共用同一个 msgworker CPU。
- hot group 是一个 Kafka key + 一个 push shard。Gateway 内部 fan-out 仍很快（gateway push enqueue 平均 <<1 ms），但 msgworker→gateway batch call 和 per-member conversation write 在共享宿主上无法维持 offered rate。
- 曾原型验证 bounded group-batch fill window 来增大 batch；没有改善 50k gate，已回退，未发布未测量的 latency trade-off。

Mongo P2P inbox write benchmark（同 3-node majority topology，临时数据库，每 run 15s）：

| Writers | Messages/s | Documents/s |    P50 |    P95 |    P99 | Errors |
| ------: | ---------: | ----------: | -----: | -----: | -----: | -----: |
|      48 |      287.9 |       575.7 | 161 ms | 304 ms | 489 ms |      0 |
|      96 |      342.5 |       684.9 | 287 ms | 489 ms | 713 ms |      0 |

这确认 P2P majority+journal write 在这个宿主上仍是硬容量点；writer 并发从 48 往上加，主要增加 queueing latency，而不是吞吐。

建议下一步（按顺序）：

1. 把 O(group-members) 的 PostgreSQL conversation write 从 per-message path 移除（topic-level summary + lazy per-user unread/read watermark），或独立 shard 这个 fan-out。
2. 增加 hot-group delivery lanes 或 protocol-level notify batching，避免一个 topic 串行通过一个 push shard 和 per-user frame write。
3. 把 P2P durability 移到专用 MongoDB replica set/shard，重跑 48/96 benchmark 后再声称更高 P2P rate。
4. 在该拓扑上重跑 100k push / 100k ACK gate；和早期 `w1`/relaxed-durability ceiling 比较，不要混用。

## 7. 2026-11-30 follow-up：30s ACK gates with 1s conversation flush

同一 scale stack 上，把 `msgworker.conversation_flush_interval` 从 100ms 提到 1s（run 后回退，因为没有让 gate pass）。Duration 30s，warmup 5s，cooldown 10s，8 generator shards，2 gateways × 2 CPU，3 msgworkers。

| Scenario   | Sent | Publish ACK | Push delta / expected | Result |
| ---------- | ---: | ----------: | --------------------: | ------ |
| `ack-100k` | 2999 |      1.367% |   1.17M / 3.00M (39%) | fail   |
| `ack-50k`  | 1500 |       36.4% |   1.09M / 1.50M (73%) | fail   |

两个 run 都是 zero gateway push/control/receipt drops、zero msgworker push/DLQ drops，Kafka lag drain 后回到 0（50k run 的 Kafka CLI discovery 不可靠，lag gate 被跳过）。100k run 的 push latency 已经几十秒，所以这是 backlog/shape limit，不是静默丢失。只放慢 conversation flush 不能让 100k/50k ACK gate 通过；移除 O(members) per-message conversation-summary write 和/或增加 hot-group delivery/protocol lane 仍是下一步。

Follow-up 更精确地隔离了 primary blocker：

- 所有流量仍落在**一个 Kafka partition 和一个 msgworker**（`msgworker-3`）；另外两个 msgworker 为 0。一个 hot topic 无论多少 replica 都是一条 ordered consumer lane。
- Push delivery 在两个 run 都 plateau 在 ~27–30k pushes/s。Client P99 35–40s，约等于 measured+cooldown 窗口；shard push counters 在 cooldown 期间继续上涨。那是 queued backlog，不是 frame loss。
- 两个 gateway 均匀分 push（49.9/50.1% 和 50.4/49.6%），server-side enqueue P99 约 3 ms，zero drops。Generator zero deficit，scheduler P99 17–32 ms。Gateway 和 generator 都不是 hot group 的吞吐限制。
- 单 Kafka broker 在 run 中严重 CPU throttled（约 3,951 throttled cgroup periods / ~376s，对比每个 gateway ~0.5s）。`ack-100k` 约 95% publish、`ack-50k` 约 57% publish 失败为 `write to kafka: context deadline exceeded`；成功 publish latency 平均 2.4–3.4s。2-CPU broker 是第二个独立瓶颈。
- 1s conversation flush 不足以让 gate pass，且已回退；每次 flush 仍约 0.4–0.5s，并在同一个 hot worker 上增加 CPU。

所以 100k/50k gate 失败在 **hot-group fan-out shape + resource-limited single Kafka broker**，不是 ACK receipt amplification。真正修复需要：split hot group into ordered delivery lanes、protocol-level notify batching，或 dedicated/HA Kafka broker + 更大 msgworker CPU budget。

## 8. 原始报告索引

原始 run 为本地证据，不随仓库提交；curated 结果见本文。下表是当时的本地目录名，不代表仓库里仍有这些文件。

| 报告目录                                            | 内容                                                    |
| --------------------------------------------------- | ------------------------------------------------------- |
| `test/loadtest/reports/perf-gates-20261201-002136/` | 2026-12-01 reference run + cgroup                       |
| `test/loadtest/reports/perf-gates-20261203-153404/` | 2026-12-03 revalidation                                 |
| `test/loadtest/reports/perf-gates-20261203-195022/` | post-hardening smoke                                    |
| `test/loadtest/reports/perf-gates-20261203-232200/` | post-P0 smoke + P2P                                     |
| `test/loadtest/reports/perf-gates-20261204-091434/` | final release revalidation                              |
| `test/loadtest/reports/perf-gates-20261130-155442/` | 2026-11-30 baseline                                     |
| —                                                   | 2026-11-30 follow-up / 30s gates 未记录 raw report 目录 |

## 9. 限制

- 单宿主、共享 CPU、容器网络；不代表生产 SLA。
- Kafka/nginx 的 CPU throttle 会直接改变结果；比较前先看 cgroup。
- 不同 run 的 `config.scale.yaml` / `config.perf.yaml`、search on/off、Kafka RF 不同，不能直接比较。
- 报告中的 `client total_pushed` 只覆盖本 shard 的 `client_msg_id`；gateway metrics 是 fan-out 事实来源。
