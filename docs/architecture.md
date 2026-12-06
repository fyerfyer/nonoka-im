# 架构

> Status: current。本文描述当前 `main` 的进程拓扑、包边界和主流程；代码和 `test/architecture/architecture_test.go` 是最终事实来源。数据归属、投递保证、故障模型和容量边界见 [design/guarantees-and-limits.md](design/guarantees-and-limits.md)。

Module path: `github.com/fyerfyer/nonoka-im`。

## 1. 系统上下文

```text
Browser / Go SDK / External Bot
        │ HTTP + WebSocket / signed webhook
        ▼
┌──────────────────────────────┐
│ cmd/nonoka-im                │
│  - HTTP / gRPC API           │
│  - WebSocket Gateway         │
│  - gRPC PushService          │
└───────┬──────────────┬───────┘
        │              │
        │              └──────────────► Redis (sessions / routing / lease / replay)
        ▼
  Kafka im-messages
        │
        ▼
┌──────────────────────────────┐       ┌──────────────────────┐
│ cmd/msgworker                │       │ PostgreSQL           │
│  - keyed ordered dispatch    │◄─────►│ users / conversations│
│  - topic_seq / msg_id        │       │ agent runs / audit   │
│  - MongoDB write + fan-out   │       └──────────────────────┘
└───────┬──────────────┬───────┘
        │              │
        ▼              ▼
   MongoDB        Gateway gRPC push
 (messages/inbox)

Agent / bot path:
IM mention/DM ──► Kafka agent-events ──► cmd/agent-worker (Eino + model_catalog)
                                      └─► cmd/bot-worker (signed webhook delivery)
Authorization: OpenFGA
```

`cmd/nonoka-im` 与 `cmd/msgworker` 是 IM 主链路；`agent-worker`、`bot-worker` 使用独立 Kafka consumer group，可独立扩缩容。所有长运行进程提供 `/metrics`，job worker 还提供 `/healthz`、`/readyz`。

## 2. 进程类型

| Binary | Kratos 类型 | Transport | Registry |
| --- | --- | --- | --- |
| `cmd/nonoka-im` | `interface` / `service` | HTTP + gRPC + WebSocket | yes |
| `cmd/msgworker` | `job` | Kafka consumer + probe server | no |
| `cmd/agent-worker` | `job` | Kafka consumer + run pool + probe servers | no |
| `cmd/bot-worker` | `job` | Kafka consumer + Webhook delivery + probe servers | no |
| `cmd/nonoka-migrate` / `authz-migrate` / `search-index` / `im-retention` | `task` | in-process one-shot | no |
| `cmd/agent-bench` / `agent-load` / `mongo-bench` | developer tool | CLI benchmark/load generator | no |

Job binary 用 `kratos.New` 启动，并实现 `transport.Server`：

- `internal/im/consumer.Worker` — Kafka consumer、delivery pool、outbox relay。
- `internal/agent/worker.Worker` — Kafka consumer、queued-run replay、executor pool、sweeper。
- `internal/bot/worker.Worker` — Kafka consumer、Webhook delivery loop。
- `internal/server.ProbeServer` — `/healthz`、`/readyz`、`/metrics`。

Kafka consumer group 本身提供分区分配和负载均衡；job 应用不注册 service registry。

## 3. Bounded contexts

| Context | Packages | Responsibility |
| --- | --- | --- |
| IM | `internal/im/{domain,app,storage/mongo,consumer,push,seq,group,search}` | 消息持久化、序列号、投递、回执、会话、群、搜索索引、Agent trigger outbox |
| LLM | `internal/llm`, `internal/data/platform` | 扁平 model catalog、provider key_ref 解析、运行时 endpoint 解析 |
| Agent | `internal/agent/{domain,port,app,app/admin,adapters,bootstrap,context,credential,eino,executor,fakeruntime,maintenance,mcp,metrics,ratelimit,runtimecache,skills,skillspec,store,sweeper,tools,worker}` | Agent 配置、run 状态机、Eino runtime、能力预设/工具策略、审批、MCP/Skill 适配器 |
| Platform | `internal/data/{platform,bot}`, `internal/httpapi`, `internal/biz` | model/MCP/skill/bot registry、admin contract、幂等端口 |
| Gateway | `internal/gateway`, `internal/gatewayregistry`, `internal/server`, `internal/service` | HTTP/gRPC/WebSocket transport 适配 |
| Shared adapters | `internal/kafka`, `internal/realtime`, `internal/messaging`, `internal/authz`, `internal/metrics`, `internal/httpx`, `internal/alert`, `internal/logging`, `internal/topic` | Kafka、realtime push、IM 集成端口、OpenFGA、metrics、HTTP client、告警、topic 命名 |

## 4. 依赖方向

```text
cmd/*                  composition only
  -> internal/service  DTO <-> app usecases
  -> internal/gateway  WebSocket protocol/session/dispatch
  -> internal/im/app   IM usecases + ports
  -> internal/agent/app Agent usecases + ports
  -> internal/agent/app/admin  agent management usecases
  -> internal/llm      direct provider catalog + endpoint resolution
  -> internal/*/domain pure entities

adapters:
  internal/im/storage/mongo -> internal/im/domain + app ports
  internal/im/consumer      -> internal/im/app + internal/kafka
  internal/im/push          -> internal/im/app + internal/realtime
  internal/data/*           -> domain/ports
  internal/agent/eino       -> internal/agent/port + tools
  internal/messaging/*      -> contracts + adapters
```

禁止依赖由 `test/architecture/architecture_test.go` 的声明式矩阵强制检查；规则默认是传递依赖（transitive），违反时会打印规则和 import path。

- `service` -> `data/*`、`im/{storage,consumer,push}`、`gateway`、Agent runtime 适配器（`agent/eino`、`agent/mcp`、`agent/tools/builtin`）、bot delivery/stream 适配器。生成的 `api/*` proto 是 service DTO 层，允许 import。
- `agent/app`（含 `app/admin`）-> `agent/eino`、`data/*`、`im/storage`、agent 适配器（`agent/adapters`、`bootstrap`、`executor`、`worker`、`store`、`runtimecache`）、`agent/tools/builtin`、`agent/mcp`、`service`、`gateway`、`httpapi`；生成的 API 不能直接 import。共享的 `internal/realtime` RunEvent contract 允许使用。
- `im/app` -> `im/{storage,consumer,push}`、`data/*`、`authz`、`service`、`gateway`、`httpapi`。
- `gateway` -> `data/*`、`im/storage`、`service`。
- `data/*` -> `httpapi`、`service`、`gateway`、生成的 `api/*`。
- `agent/domain`、`im/domain`、`bot/domain` -> gorm、MongoDB driver、Eino、`net/http`、生成的 API、`data`、`service`、`gateway`、agent app/eino、`im/storage`、`realtime`。
- `agent/port` -> gorm、MongoDB driver、Eino、`net/http`、生成的 API、`data`、`agent/eino`、`service`。
- `realtime` shared contract -> `data/*`、`im/storage`、`service`、`gateway`。
- `internal/messaging` root -> storage/data adapters。
- `bot/app` -> data、bot adapters/delivery/stream、service、gorm、MongoDB driver。
- `internal/llm` -> `agent/eino`、`data`、`service`。
- `agent/skillspec` -> `agent/eino`、`data`、gorm、MongoDB driver、`net/http`。
- `agent/bootstrap` -> `data`；`data/agent` -> `data/im`。

## 5. Topic 授权

P2P 和 system topic 的 ACL 直接编码在 topic 名里：

- `p2p_<uid1>_<uid2>`：任一参与者可读写。
- `sys_<uid>`：只有该用户可读写。

`internal/topic.AuthorizeDirect` 是共享规则；`internal/authz` 在查询 OpenFGA 之前先应用它。群 topic 仍以 OpenFGA 为唯一事实来源。正向 OpenFGA 检查会短暂缓存；应用写操作会清缓存。这样 P2P 热路径不依赖 OpenFGA，同时不会产生第二套群 ACL。

## 6. IM 消息流

```text
WS/HTTP -> im/app.MessageService.Send -> Kafka im-messages
Kafka -> im/consumer.Worker -> im/app.MessageService.HandleIncoming
                              -> im/storage/mongo (message + agent outbox)
                              -> conversations (PostgreSQL)
                              -> im/app.PushService -> gateway gRPC
                              -> im/app.OutboxService -> Kafka agent-events
```

关键不变量：

- `domain.Message` 是边界类型；protobuf 映射在 `internal/im/consumer`，BSON 映射在 `internal/im/storage/mongo`。
- `im/app` 负责序列号决策、bot trigger 策略和 conversation fan-out；storage adapter 只持久化。
- Kafka producer key 使用 `Murmur2Balancer`。`im-messages` 按 topic key，保证同一会话的持久化顺序。
- `agent-events` 也按 topic key（不是 event id）：session ordering 必须在 dispatch 前成立；hot conversation 会落到一个 dispatch lane，但 run 仍在独立 worker pool 上执行。
- Kafka consumer 使用 `FetchMessage`，只有 handler 成功或消息安全进入 DLQ 后才显式 commit。commit 失败会保留 offset，后续 batch 不能隐式跳过。
- `topic_seq` 使用 MongoDB per-topic durable allocator。单条原子 pipeline update 预留下一个 seq 或 batch；生产不在 Kafka rebalance 后复用进程内 range。Redis `INCR` 只是测试/小规模嵌入的 fallback。msgworker 启动时会先把 `topic_seqs.max_seq` 抬到 `messages`、`inboxes`、`mention_inboxes` 的最高持久化 seq，再开始消费。
- 同 topic 的群消息可以 drain 成一个内部 `PushService/BatchPushMessages` RPC。Gateway 按顺序把 message slice 应用到每个 recipient，因此 per-user `topic_seq` 顺序不变。
- 群 fan-out 把一批 recipient 拆成最多 `group_fanout_lanes` 条有序 lane（1000 人默认 4 条）；chunk 内顺序执行，用户固定映射到一条 lane。
- 群 ACK 会聚合：不会为每个 recipient/message 写一行 `delivery_status`，每个 gateway 每个 `(topic, topic_seq)` 最多发一个 delivery receipt。P2P/system ACK 仍更新 inbox。
- Agent trigger outbox 与消息写入同事务。Search index outbox 是派生数据，commit 后 best-effort 入队；丢失的任务可以用 `cmd/search-index` 重建。

更细的消息语义见 [design/message-delivery.md](design/message-delivery.md) 和 [design/hot-group-fanout.md](design/hot-group-fanout.md)。

## 7. Agent 消息流

```text
IM mention/DM
  -> im outbox -> Kafka agent-events (key=topic)
  -> agent-worker consumer
       -> 批量落 queued run (agent_runs)
       -> interactive / batch worker pool
       -> ClaimRunsWithQuota (FOR UPDATE SKIP LOCKED + attempt fence)
       -> Eino runtime + model_catalog + tools/MCP/Skills
       -> approval / checkpoint resume (if needed)
       -> final answer via internal HTTP -> IM message
       -> run events -> Gateway stream lane -> client
```

关键点：

- `agent_runs.run_class` 决定 interactive 或 batch pool；batch pool 不占 interactive worker。
- replay 使用 `agent_queue_heads` 做 per-agent 公平轮转；`disable_fair_scheduler: true` 只用于回滚/诊断。
- stale running run 由单 leader sweeper 回收；所有终态写入带 attempt fence。
- 写类 MCP 工具会中断为审批卡片（`MSG_TYPE_AGENT_CARD`），审批后从 PostgreSQL checkpoint 恢复。
- run 事件通过 `port.StreamEvent` → `realtime.RunEvent` → Gateway `CMD_AGENT_RUN_EVENT_BATCH`；Redis 保存每个 run 最近 500 条事件（15m TTL）供 `GET /v1/agent-runs/{id}/events?afterSeq=` 重连回放。
- 非 delta 事件落 `agent_run_steps`；回答来源落 `agent_run_citations`。
- `model_catalog` 是扁平表；provider key 只存在于进程环境，API 只返回 `key_ref` / `key_configured`。

更细的 run 生命周期、审批和工具策略见 [design/agent-runtime.md](design/agent-runtime.md)；调度公平性见 [design/agent-scheduling.md](design/agent-scheduling.md)。

## 8. External Bot 消息流

```text
IM mention/DM
  -> Kafka agent-events
  -> bot-worker
       -> 解析外部 bot / mention / DM
       -> bot_deliveries (PostgreSQL, idempotent)
       -> signed webhook POST (Standard Webhooks)
       -> retry / cleanup
```

外部 bot 的运行时 API、Webhook 签名、重试和 stream 协议见 [reference/bot-protocol.md](reference/bot-protocol.md)。Webhook 和 MCP 私网访问默认拒绝，需要显式开启。

## 9. 存储职责

| 存储 | 权威数据 |
| --- | --- |
| PostgreSQL | users、auth、conversations、agent runs/approvals/usage/audit、外部 bot 投递、幂等键 |
| Redis | refresh token、session/routing、gateway heartbeat、Snowflake node lease、push retry queue、Agent run replay、可选 seq fallback |
| MongoDB | messages、inboxes、mentions、topic sequence floors、IM files、search index outbox、agent trigger outbox |
| Kafka | `im-messages`、`agent-events` 及其 DLQ / parked topic |
| OpenFGA | 群成员、Agent 分享、平台管理员等授权关系 |

Redis 不是消息的 durable store；MongoDB 才是消息正文、inbox 和 topic sequence floor 的权威来源。Redis 丢失后客户端需要重新认证，但不会丢已持久化消息。

数据归属、跨存储一致性、at-least-once 投递、故障模型和容量边界的完整说明见 [design/guarantees-and-limits.md](design/guarantees-and-limits.md)；Helm profile 与 IM-only API 范围见 [operations/deployment-matrix.md](operations/deployment-matrix.md)。

## 10. 配置、生命周期与可观测性

- job 进程（msgworker、agent-worker、bot-worker）使用 Kratos config + `-conf` + `internal/conf`。
- `configs/agent-worker.yaml` 和 gateway 共用 `Bootstrap` schema；环境变量只覆盖 YAML 和注入 secret。
- `NONOKA_ENV=production` 启用 fail-closed secret 校验（`internal/envguard`）；demo/弱 secret 会拒绝启动。
- Compose 拓扑先跑一次性 `migrate` service，应用副本设置 `DB_MIGRATE=off`，避免并发 goose / `CREATE INDEX CONCURRENTLY` 竞争。
- `/healthz` 是 liveness；`/readyz` 检查 Kafka consumer 首次读取和 PostgreSQL/MongoDB ping；`/metrics` 暴露 Prometheus。
- Gateway `PushService` gRPC 方法要求 `INTERNAL_PUSH_TOKEN`；gRPC 端口是内部控制面，不能公开暴露。
- Gateway WebSocket 连接、msgworker background loop 和 job 进程都有 bounded shutdown 路径。

## 11. 新代码放哪里

| 要加的东西    | 放哪里                                                                                    |
| ------------- | ----------------------------------------------------------------------------------------- |
| 新 HTTP API   | `api/...proto` → `make api` → `internal/service` → `internal/biz`/`app` → `internal/data` |
| 新 Agent 工具 | `internal/agent/tools/catalog` + `internal/agent/tools/builtin`（或 `mcp`）               |
| 新 Agent 策略 | `internal/agent/domain`（纯规则）或 `internal/agent/app`（编排）                          |
| 新 Kafka job  | `internal/<domain>/{app,consumer,worker}`；`cmd/<job>` 只装配                             |
| 新存储        | `internal/data/<domain>` 的 row model + mapper；domain 保持无 tag                         |
| 新搜索后端    | 实现 `internal/im/app.SearchIndex`，在 composition root 替换 provider                     |

完整边界规则和测试要求见 [AGENTS.md](../AGENTS.md)。
