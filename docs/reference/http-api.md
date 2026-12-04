# HTTP API 契约

> 适用于 `/v1` 下的 IM、Agent、MCP、Skill、Bot 和管理接口，以及 SDK / Web 客户端。完整 OpenAPI 见 [openapi.yaml](../../openapi.yaml)；手写路由见本文第 9 节。

## 1. JSON 命名与 64 位 ID

- 所有响应字段使用 camelCase：`agentId`、`actorUserId`、`nextCursor`、`hasMore`。
- 请求体保留现有字段；新接口必须使用 camelCase。
- 时间使用 RFC3339（Go `time.Time` 默认序列化）。
- 不返回内部字段：派生的 `LastError`、`AttemptID`、密封密钥、prompt 原文、工具参数原文。
- `msgId`、`replyMsgId`、`triggerMsgId` 和 citation `msgId` 是 64 位 Snowflake，可能超过 JavaScript `2^53`。HTTP/protojson 和 Agent JSON 对这些字段一律返回十进制字符串；Web/JS 客户端必须按字符串比较和存储，禁止经过 `Number()`。
- ACK/已读回执以 `(topic, topic_seq)` 为权威定位键；客户端不需要回传 `msg_id`。服务端从存储取 canonical id 生成 delivery receipt。

## 2. 错误信封

所有失败响应：

```json
{
  "code": "APPROVAL_EXPIRED",
  "message": "approval expired",
  "retryable": false,
  "retryAfterMs": 0,
  "requestId": "4ae64ec9-..."
}
```

- `code` 是稳定机器码；`message` 面向用户，5xx 固定为 `internal error`，不泄漏数据库/模型细节。
- `retryable` 为 true 时客户端可按 `retryAfterMs` 重试；`0` 表示未给出。
- `requestId` 来自 `X-Request-Id`（缺省时服务端生成），并在响应头回写。

常用错误码：

| HTTP | code                      | 场景                      |
| ---- | ------------------------- | ------------------------- |
| 400  | `INVALID_ARGUMENT`        | 参数、游标、审批动作非法  |
| 401  | `UNAUTHORIZED`            | 缺少/无效 JWT             |
| 403  | `FORBIDDEN`               | 资源无权访问              |
| 404  | `NOT_FOUND`               | Agent/Run/Approval 不存在 |
| 409  | `DRAFT_CONFLICT`          | 草稿 revision 冲突        |
| 409  | `RUN_STATE`               | Run 状态不允许该动作      |
| 409  | `APPROVAL_EXPIRED`        | 审批已过期                |
| 409  | `APPROVAL_NOT_PENDING`    | 审批已被处理/消费         |
| 409  | `IDEMPOTENCY_IN_PROGRESS` | 同 key 请求仍在执行       |
| 409  | `IDEMPOTENCY_MISMATCH`    | 同 key 但请求体不同       |
| 500  | `INTERNAL`                | 未分类内部错误            |
| 503  | `SEARCH_UNAVAILABLE`      | 搜索未配置或不可用        |

## 3. 分页

列表接口：

```json
{
  "items": [],
  "nextCursor": "eyJvZmZzZXQiOjJ9",
  "hasMore": true
}
```

- 查询参数：`limit`（默认 50，最大 200）、`cursor`（不透明字符串）。
- `nextCursor` 仅在 `hasMore=true` 时返回；客户端原样回传。
- Agent 列表先按 OpenFGA 可见性过滤，再填充页面，因此不会出现“空页但 hasMore=true”。
- 已支持：`GET /v1/agents`、`GET /v1/agents/{id}/runs`、`GET /v1/agent-approvals`。

## 4. 幂等键

- 请求头：`Idempotency-Key: <uuid>`，长度 ≤ 255。
- 作用于 `POST/PUT/PATCH`；`GET/DELETE` 忽略。
- 作用域：`(user_id, key)`；不同用户可使用相同 key。
- 请求指纹：`sha256(method + path + body)`。
- 行为：
  - 首次请求：执行并保存 `{status, body}`；
  - 相同 key + 相同指纹：返回保存的响应，响应头 `Idempotent-Replayed: true`；
  - 相同 key + 不同指纹：409 `IDEMPOTENCY_MISMATCH`；
  - 同 key 仍在执行：409 `IDEMPOTENCY_IN_PROGRESS`；
  - 进程崩溃留下的 `in_progress` 记录在锁过期（默认 30s）后可被下一次请求接管。
- 存储：PostgreSQL `idempotency_keys`（migration `003`），响应体为 JSON 文本。

## 5. 路由清单

### Auth / User / Dispatch

| 方法 | 路径                           | 说明                              |
| ---- | ------------------------------ | --------------------------------- |
| POST | `/v1/auth/register`            | 注册                              |
| POST | `/v1/auth/login`               | 登录，返回 access + refresh token |
| POST | `/v1/auth/refresh`             | 轮换 refresh token                |
| POST | `/v1/auth/logout`              | 撤销 refresh token                |
| GET  | `/v1/users/search`             | 搜索用户                          |
| GET  | `/v1/users/{user_id}/presence` | 查询在线状态                      |
| GET  | `/v1/dispatch/gateway`         | 获取推荐 WebSocket gateway        |

### Conversation / Group / Message

| 方法   | 路径                                      | 说明                                 |
| ------ | ----------------------------------------- | ------------------------------------ |
| GET    | `/v1/conversations`                       | 会话列表、未读数、最后消息           |
| POST   | `/v1/conversations/{topic}/read`          | 标记已读                             |
| POST   | `/v1/groups`                              | 创建群                               |
| GET    | `/v1/groups`                              | 我的群列表                           |
| GET    | `/v1/groups/{group_id}`                   | 群详情                               |
| POST   | `/v1/groups/{group_id}/members`           | 添加成员                             |
| DELETE | `/v1/groups/{group_id}/members/{user_id}` | 移除成员                             |
| GET    | `/v1/groups/{group_id}/members`           | 成员列表                             |
| POST   | `/v1/message/send`                        | HTTP 发送消息（WebSocket fallback）  |
| GET    | `/v1/message/pull`                        | 拉取离线/历史消息                    |
| GET    | `/v1/message/by-client-id`                | 按 `client_msg_id` 查 canonical 消息 |
| GET    | `/v1/message/search`                      | topic 内关键词搜索                   |

### Agent 管理 / 运行 / 审批

| 方法   | 路径                                       | 说明                       |
| ------ | ------------------------------------------ | -------------------------- |
| GET    | `/v1/agents`                               | Agent 列表                 |
| POST   | `/v1/agents`                               | 创建 Agent                 |
| GET    | `/v1/agents/{id}`                          | Agent 详情                 |
| PUT    | `/v1/agents/{id}/draft`                    | 更新草稿                   |
| POST   | `/v1/agents/{id}/publish`                  | 发布版本                   |
| POST   | `/v1/agents/{id}/restore`                  | 从版本恢复草稿             |
| POST   | `/v1/agents/{id}/status`                   | 启用/停用                  |
| DELETE | `/v1/agents/{id}`                          | 删除 Agent（owner）        |
| GET    | `/v1/agents/{id}/versions`                 | 版本列表                   |
| GET    | `/v1/agents/{id}/versions/{version}`       | 版本详情                   |
| GET    | `/v1/agents/{id}/shares`                   | 分享列表                   |
| PUT    | `/v1/agents/{id}/shares`                   | 修改分享                   |
| GET    | `/v1/agents/{id}/runs`                     | Agent run 列表             |
| GET    | `/v1/agents/{id}/usage`                    | Agent 用量                 |
| GET    | `/v1/agent-runs/{id}`                      | Run 详情                   |
| GET    | `/v1/agent-runs/{id}/events`               | Run 事件回放（`afterSeq`） |
| GET    | `/v1/agent-runs/by-reply/{msg_id}`         | 按回复消息查 run           |
| GET    | `/v1/agent-runs/by-client/{client_msg_id}` | 按 client id 查 run        |
| POST   | `/v1/agent-runs/{id}/cancel`               | 取消                       |
| POST   | `/v1/agent-runs/{id}/retry`                | 重试                       |
| POST   | `/v1/agent-runs/{id}/skip`                 | 跳过                       |
| GET    | `/v1/agent-approvals`                      | 审批列表                   |
| GET    | `/v1/agent-approvals/{id}`                 | 审批详情                   |
| POST   | `/v1/agent-approvals/{id}/approve`         | 批准                       |
| POST   | `/v1/agent-approvals/{id}/reject`          | 拒绝                       |

### Model / MCP / Skill / Tool

| 方法   | 路径                                        | 说明                        |
| ------ | ------------------------------------------- | --------------------------- |
| GET    | `/v1/models`                                | 模型目录                    |
| POST   | `/v1/models`                                | 创建模型（平台管理员）      |
| PATCH  | `/v1/models/{id}`                           | 更新模型                    |
| DELETE | `/v1/models/{id}`                           | 删除模型                    |
| POST   | `/v1/models/probe`                          | probe provider `/v1/models` |
| GET    | `/v1/mcp/servers`                           | MCP server 列表             |
| POST   | `/v1/mcp/servers`                           | 登记 MCP server             |
| GET    | `/v1/mcp/servers/{id}`                      | MCP server 详情             |
| PATCH  | `/v1/mcp/servers/{id}`                      | 更新                        |
| DELETE | `/v1/mcp/servers/{id}`                      | 删除                        |
| POST   | `/v1/mcp/servers/{id}/discover`             | 发现工具                    |
| POST   | `/v1/mcp/servers/{id}/test`                 | 健康检查                    |
| POST   | `/v1/mcp/servers/{id}/status`               | 启用/停用                   |
| POST   | `/v1/mcp/servers/{id}/review`               | 管理员审核                  |
| GET    | `/v1/mcp/servers/{id}/tools`                | 工具列表                    |
| GET    | `/v1/mcp/connections`                       | per-user MCP 连接           |
| PUT    | `/v1/mcp/connections/{id}`                  | 建立/更新连接               |
| DELETE | `/v1/mcp/connections/{id}`                  | 删除连接                    |
| GET    | `/v1/skills`                                | Skill 列表                  |
| POST   | `/v1/skills`                                | 创建 Skill                  |
| GET    | `/v1/skills/{id}`                           | Skill 详情                  |
| PATCH  | `/v1/skills/{id}`                           | 更新                        |
| DELETE | `/v1/skills/{id}`                           | 删除                        |
| POST   | `/v1/skills/{id}/versions`                  | 新增版本                    |
| POST   | `/v1/skills/{id}/review`                    | 审核 Skill                  |
| POST   | `/v1/skills/{id}/versions/{version}/review` | 审核版本                    |
| GET    | `/v1/agent-tools`                           | 工具目录/策略               |

### Admin / Bot 管理

| 方法   | 路径                                            | 说明                         |
| ------ | ----------------------------------------------- | ---------------------------- |
| GET    | `/v1/admin/quotas`                              | 配额列表                     |
| PUT    | `/v1/admin/quotas/{scope}/{key}`                | 更新配额                     |
| DELETE | `/v1/admin/quotas/{scope}/{key}`                | 重置配额                     |
| GET    | `/v1/admin/usage/top`                           | Top usage                    |
| GET    | `/v1/admin/audit-events`                        | 审计列表                     |
| GET    | `/v1/admin/audit-events/{id}`                   | 审计详情                     |
| GET    | `/v1/admin/agent-outbox/failed`                 | 失败 outbox                  |
| POST   | `/v1/admin/agent-outbox/{id}/replay`            | 单条 replay                  |
| POST   | `/v1/admin/agent-outbox/replay`                 | 批量 replay                  |
| GET    | `/v1/admin/gateways`                            | gateway registry（手写路由） |
| GET    | `/v1/bots`                                      | 我的 Bot                     |
| POST   | `/v1/bots`                                      | 创建 Bot                     |
| GET    | `/v1/bots/directory`                            | Bot 目录                     |
| GET    | `/v1/bots/{id}`                                 | Bot 详情                     |
| PATCH  | `/v1/bots/{id}`                                 | 更新                         |
| DELETE | `/v1/bots/{id}`                                 | 删除                         |
| GET    | `/v1/bots/{id}/tokens`                          | token 列表                   |
| POST   | `/v1/bots/{id}/tokens`                          | 创建 token                   |
| DELETE | `/v1/bots/{id}/tokens/{token_id}`               | 撤销 token                   |
| GET    | `/v1/bots/{id}/webhook`                         | Webhook 配置                 |
| PUT    | `/v1/bots/{id}/webhook`                         | 设置 Webhook                 |
| DELETE | `/v1/bots/{id}/webhook`                         | 删除 Webhook                 |
| POST   | `/v1/bots/{id}/webhook/rotate`                  | 轮换 secret                  |
| POST   | `/v1/bots/{id}/webhook/test`                    | 测试投递                     |
| GET    | `/v1/bots/{id}/deliveries`                      | 投递日志                     |
| POST   | `/v1/bots/{id}/deliveries/{delivery_id}/replay` | replay 投递                  |
| GET    | `/v1/bots/{id}/usage`                           | Bot 用量                     |

## 6. Agent DTO

`AgentView`（camelCase）：

```json
{
  "id": 1,
  "botUserId": 9,
  "ownerUserId": 8,
  "name": "assistant",
  "description": "",
  "status": "active",
  "currentVersion": 1,
  "canManage": true,
  "canOwn": true,
  "draftChanged": false,
  "draft": {
    "instruction": "...",
    "modelId": 3,
    "tools": [],
    "capabilityPresets": [],
    "toolPolicies": {},
    "maxTokens": 4096,
    "mcpBindings": [],
    "skills": [],
    "revision": 1
  },
  "published": {
    "version": 1,
    "modelId": 3,
    "modelKey": "deepseek-chat",
    "instruction": "...",
    "tools": [],
    "maxTokens": 4096,
    "createdAt": "..."
  }
}
```

- `draft` 只对有管理权限的调用者返回。
- `modelId` 引用扁平 `model_catalog`；`modelKey` 是发布时冻结的上游模型名。
- 不再返回 `baseUrl` / `hasApiKey`；provider 配置属于模型目录，密钥只存在于进程环境。

`RunView` 由 domain 类型序列化：`id, eventId, agentId, agentVersion, sessionId, actorUserId, topic, msgId, topicSeq, status, errorCode, errorClass, attempts, leaseUntil, nextAttemptAt, replyMsgId, replyClientMsgId, checkpointId, sideEffectAt, inputTokens, outputTokens, totalTokens, modelKey, estimatedCostUsd, traceId, retryAfterAt, lastError, runClass, steps, toolInvocations, citations, createdAt, startedAt, finishedAt`。

`ApprovalView`：`id, runId, toolCallId, tool, argsSummary, argsHash, approverId, status, expiresAt, decidedAt, decidedBy, consumedAt, createdAt, updatedAt`。`argsSummary` 是脱敏摘要，原始参数只在 checkpoint 中。

## 7. 审批状态机

```text
pending -> approved -> consumed
pending -> rejected -> consumed
pending -> expired  -> consumed（resume 时按拒绝处理）
```

- `approve/reject` 只在 `pending` 且 `expires_at > now()` 时成功；过期返回 `APPROVAL_EXPIRED`。
- resume 前原子消费；重复投递/双击不会再次执行写工具。
- `GET /v1/agent-approvals?status=pending` 供待审批列表和多端刷新。

## 8. Run 状态机

```text
queued -> running -> completed
                 -> failed
                 -> waiting_approval -> queued -> running ...
                 -> cancelled
```

- 只有 worker 能 `queued -> running`，带 `lease_until` 与 `attempt_id`。
- 所有终态写入必须带 attempt fence；旧 worker 的写入返回 0 行。
- `waiting_approval` 阻塞同 session 后续 run（默认严格顺序）。
- 可重试错误带 `next_attempt_at` 回到 queued；不可重试错误立即 failed。

## 9. 未包含在 openapi.yaml 的手写路由

`openapi.yaml` 由 `make api` 从 protobuf 生成，只覆盖 proto 定义的 HTTP 路由。以下路由在 `internal/server/http.go` 或业务 handler 中手工注册，不会出现在生成文件里；不要手工编辑 `openapi.yaml`。

| 路由                                              | 说明                                                            |
| ------------------------------------------------- | --------------------------------------------------------------- |
| `POST /v1/files`                                  | multipart 上传附件（JWT）                                       |
| `GET /v1/files/{file_id}`                         | 下载附件（JWT + 归属校验）                                      |
| `POST /v1/files/{file_id}/share`                  | 生成分享/引用信息                                               |
| `POST /v1/files/{file_id}/sign`                   | 生成短 TTL 媒体签名 URL                                         |
| `GET /v1/media/{file_id}`                         | 用 `uid` / `exp` / `sig` 查询参数访问签名媒体，仍会复核访问权限 |
| `GET /v1/bot/me`                                  | bot token 自检                                                  |
| `POST /v1/bot/messages`                           | bot 发送消息（支持 `client_msg_id` 幂等）                       |
| `GET /v1/bot/messages/by-client-id/{clientMsgId}` | 按 client id 查询投递结果                                       |
| `GET /v1/bot/messages`                            | bot 历史消息                                                    |
| `POST /v1/bot/streams`                            | 创建 ephemeral bot 流                                           |
| `POST /v1/bot/streams/{streamId}/chunks`          | 追加流式片段                                                    |
| `POST /v1/bot/streams/{streamId}/finalize`        | 结束流并落成消息                                                |
| `DELETE /v1/bot/streams/{streamId}`               | 中止流                                                          |
| `GET /v1/admin/gateways`                          | 平台管理员查看 gateway registry                                 |
| `GET /healthz` / `GET /readyz`                    | gateway 探针                                                    |
| `GET /metrics`                                    | Prometheus（可选 `OBSERVABILITY_METRICS_TOKEN`）                |
| `GET /ws`                                         | WebSocket 升级入口                                              |
| `/debug/pprof/*`                                  | pprof（可选 token 或禁用）                                      |

Bot 运行时路由的完整语义、签名和流式协议见 [bot-protocol.md](bot-protocol.md)。

## 10. 认证与授权

- 普通 HTTP API 使用 `Authorization: Bearer <access token>`。
- Bot runtime API 使用 `Authorization: Bearer <bot token>`（不是用户 JWT）。
- 平台管理员身份在 OpenFGA `platform:global#admin`；`AGENT_ADMIN_USER_IDS` 只在启动时幂等 bootstrap。
- Agent 资源使用 OpenFGA 角色 viewer/editor/owner；owner 独占删除和分享变更。
- 群消息、文件、搜索结果和 Agent 工具都必须先按 topic/资源授权，不能只靠前端过滤。
