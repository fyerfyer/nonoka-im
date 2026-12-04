# Agent 运行时

> Status: current。本文描述 Agent 平台的配置、事件入口、run 生命周期、执行、审批、工具/MCP/Skill、stream、配额和审计。HTTP/API 字段见 [../reference/http-api.md](../reference/http-api.md)。

## 1. 组成

```text
IM mention/DM
  -> im outbox (transactional)
  -> Kafka agent-events (key=topic)
  -> agent-worker consumer
       -> EnqueueRunsWithQuota (queued agent_runs)
       -> ClaimRunsWithQuota (interactive / batch pools)
       -> Eino runtime (model_catalog + tools + MCP + Skills)
       -> approval / checkpoint resume
       -> final answer -> IM HTTP API
       -> run events -> Gateway stream lane
```

Agent 平台不是一个独立的 LLM gateway。`internal/llm` 只维护扁平的 `model_catalog`、provider `key_ref` 解析和运行时 endpoint 解析；真正的 run 执行在 `cmd/agent-worker` + `internal/agent`。

## 2. Model catalog

`model_catalog` 是平台管理员策展的扁平表，一行代表一个可用模型：

- `provider`：`openai` / `deepseek` / `openrouter` / `vllm` 等 OpenAI-compatible provider。
- `base_url`：上游 endpoint。
- `model_key`：上游模型名。
- `key_ref`：环境变量名，例如 `DEEPSEEK_API_KEY`；provider key 的值只存在于进程环境。
- `max_tokens_field`、`reasoning_effort`、价格、上下文窗口等运行时参数。
- `enabled` / `curated`：未策展或禁用的模型不能绑定到 Agent。

Agent 只引用 `model_id`。发布时把 `model_id`/`model_key` 冻结到 `agent_versions`，避免 catalog 后续修改改变已发布 Agent 的行为。API 只向平台管理员返回 `base_url`、`key_ref` 和 `key_configured`，不返回 key 值。

Bootstrap 模型由 `LLM_BOOTSTRAP_*` 配置；`agent-worker` 在没有可用模型时会明确告警，IM 主链路不受影响。

## 3. 事件入口与 queued run

- IM 消息的 Agent trigger 写在 transactional outbox 中，与消息持久化同事务；outbox relay 按 topic FIFO 发布到 `agent-events`。
- `agent-events` 以 topic 为 Kafka key，保证同一会话的触发在 dispatch 前保序；hot conversation 会固定到一个 dispatch lane，但 run 仍可在多个 worker 上执行。
- consumer 不直接执行模型，只把事件批量落成 queued run。一次事件的多 agent 目标共享一个事务（`EnqueueRunsWithQuota`），同时做 session upsert、daily runs 聚合和配额检查。
- `agent_runs.run_class` 决定执行池：
  - `interactive`：IM 用户等待回复的 run，默认。
  - `batch`：后台任务、长任务、未来 workflow；由 `batch_run_workers` 独立 pool 执行，不占 interactive worker。
- `AGENT_MAX_CONCURRENT_RUNS` 仍是 per-agent 总硬上限；run class 只隔离执行资源，不绕过配额。

## 4. Claim 与 run 状态机

```text
queued -> running -> completed
                 -> failed
                 -> waiting_approval -> queued -> running ...
                 -> cancelled
```

- 只有 worker 能 `queued -> running`，写入 `lease_until` 和 `attempt_id`。
- `ClaimRunsWithQuota` 使用 `FOR UPDATE SKIP LOCKED` 批量 claim，并在一次查询里获取 user/agent/session advisory lock；每个 scope 只 count 一次 running。
- 每次 claim 生成独立 attempt token；所有终态写入必须带 attempt fence，旧 worker 的写入返回 0 行。
- 可重试错误带 `next_attempt_at` 回到 queued；不可重试错误立即 failed。
- `waiting_approval` 默认阻塞同 session 后续 run（严格顺序）。
- `run_timeout`、`lease`、`heartbeat` 控制执行租约；sweeper 单 leader 回收 stale running run，超过 `max_attempts` 后 failed。
- terminal run event 先在 PostgreSQL 中 claim（`terminal_event_at`），broadcaster 接受后再标记 `terminal_event_published_at`；agent-worker 会 reconcile 超过 claim lease 的 terminal 行。

公平调度细节见 [agent-scheduling.md](agent-scheduling.md)。

## 5. 执行

`internal/agent/eino` 是 Eino 适配器，负责：

- 从 `agent_versions` 读取 instruction、model、tools、capability presets、MCP/Skill bindings。
- 通过 `internal/agent/port` 调用模型端点；provider 有 per-endpoint 并发上限、429/5xx circuit breaker、`Retry-After` 冷却和可选 Redis RPM/TPM。
- 通过工具 registry 执行内置工具或 MCP 工具；工具调用前后检查 OpenFGA、capability preset 和 `auto|ask|deny` 策略。
- 把每次模型调用、工具调用、token 和 cost 写入 usage；最终回答通过 `internal/messaging/httpclient` 发回 IM。
- 在 PostgreSQL checkpoint store 保存 Eino 状态；审批中断后从 checkpoint 恢复，而不是重新执行已完成的工具。

`internal/agent/app` 负责编排：Harness、审批、finalize、quota guard、usage buffer、reply reconciler、stream。`eino` 不做业务分支。

## 6. 工具、MCP 与 Skill

### 内置工具

工具元数据在 `internal/agent/tools/catalog`，实现（或适配器）在 `internal/agent/tools/builtin` / `internal/agent/mcp`。每个工具声明 category、risk、default policy、side effect 和 summarize 行为。当前内置工具：

- `search_messages`
- `get_conversation_context`
- `send_message`
- `read_file`
- `get_topic_info`
- `get_my_info`
- `list_my_groups`
- `get_group_members`
- 隐藏系统工具 `get_current_time`

新工具必须用 Eino `utils.InferTool` + typed request structs；不要在 `eino` 里写 `switch toolName`。

### 工具策略

- `auto`：直接执行。
- `ask`：中断为审批卡片，用户批准后从 checkpoint 恢复。
- `deny`：直接拒绝。
- CapabilityPreset 把一组工具和默认策略打包给 Agent；per-Agent 可以覆盖。
- 写类 MCP 工具默认 `ask`；敏感动作写 `audit_events`。

### MCP

- 支持 Streamable HTTP 发现、per-user 凭据、SSRF guard、健康检查、共享审核和 circuit breaker。
- 共享/公开 MCP 需要管理员审核；共享 Agent 必须使用 per-user MCP connection。
- 私有 MCP/Skill 不允许绑定到已共享 Agent。
- OAuth 暂缓。

### Skill

- `skillspec` 解析和校验 `SKILL.md`；Skill 有版本、checksum、审核状态。
- 用户可自助登记/上传；共享/公开资源需要管理员审核。
- Skill middleware 通过 `internal/agent/skills` 注入 Eino。

## 7. 审批

```text
pending -> approved -> consumed
pending -> rejected -> consumed
pending -> expired  -> consumed（resume 时按拒绝处理）
```

- `approve/reject` 只在 `pending` 且 `expires_at > now()` 时成功；过期返回 `APPROVAL_EXPIRED`。
- resume 前原子消费；重复投递/双击不会再次执行写工具。
- `GET /v1/agent-approvals?status=pending` 供待审批列表和多端刷新。
- 审批卡片通过 `MSG_TYPE_AGENT_CARD` 作为普通 IM 消息发送；批准/拒绝走 HTTP API。

## 8. Streaming 与 replay

- `port.StreamEvent` 是运行时事件 contract；`realtime.RunEvent` 负责 Gateway 路由。
- Gateway 使用独立的 stream lane（256 帧 / 1 MiB）；`RunEventBatcher` 提供 per-user 10ms 聚合，最多 64 条 / 256 KiB；terminal/durable 事件立即 flush。
- heartbeat 不写 replay、不占 seq。
- Redis 用单条 Lua 脚本（INCR + RPUSH + LTRIM + EXPIRE）保存每个 run 最近 500 条事件，TTL 15m；`GET /v1/agent-runs/{id}/events?afterSeq=` 供重连回放。
- 非 delta 事件落 `agent_run_steps`；最终回答仍是普通 IM 消息，通过 `reply_msg_id` 关联。
- `pkg/sdk` 的 `RunStream` 负责 replay + live + polling fallback，并按 `(runID, seq)` 去重。

## 9. 配额与限流

- user/agent 每日与每月 runs、cost、tokens 配额。
- per-agent 并发、max tool turns。
- 可选 per-agent Redis RPM/TPM。
- `quota_guard_cache` 5s TTL；admin update/reset 时失效。
- 配额是硬上限；provider 429/5xx 是外部硬约束，worker 扩容不能消除。
- 超限返回稳定错误码；API 和 run detail 暴露可解释的 usage/cost。

## 10. 审计与保留

- 敏感动作写 append-only `audit_events`：actor/action/resource/before-after（白名单脱敏）/request-id/trace-id/ip。
- 审计同步写失败时进入 `audit_outbox`；已提交的业务动作不会因审计失败回滚。
- Agent retention 默认 terminal runs 180 天、usage 365 天，turns opt-in；audit 默认 365 天。
- retention 的删除顺序、归档和分区评估见 [../operations/retention.md](../operations/retention.md)。

## 11. 失败模式

| 失败                | 行为                                                               |
| ------------------- | ------------------------------------------------------------------ |
| provider 429/5xx    | 按 endpoint 并发/backoff/circuit breaker 重试；不可重试错误 failed |
| worker 崩溃         | lease 过期后 sweeper 回收；attempt fence 防止旧 worker 写入        |
| 审批超时            | `APPROVAL_EXPIRED`；resume 按拒绝处理                              |
| MCP 不可用          | circuit open + 工具错误；不阻塞其他 run                            |
| 写工具重复执行      | approval 原子消费 + checkpoint resume + attempt fence              |
| Redis replay 丢失   | run detail 仍可从 `agent_run_steps`/DB 读取；不影响最终 IM 消息    |
| Kafka 重复事件      | `agent_runs` 幂等 enqueue；不会重复创建同一 run                    |
| terminal event 竞争 | PG claim + published marker；broadcaster 接受后才算成功            |

## 12. 非目标

- 不在本仓库提供独立 LLM gateway 或 per-Agent virtual key。
- 不把 prompt/正文/密钥写入 audit。
- 不实现 OAuth MCP。
- 不做跨 cell 多集群调度；当前部署保持单 cell。
- 不新增公开的任意 prompt 异步提交 API。
