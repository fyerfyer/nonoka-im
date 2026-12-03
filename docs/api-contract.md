# API 契约

> 适用于 `/v1` 下的 Agent / MCP / Skill / 管理接口，以及 SDK 与前端客户端。
> 错误信封、分页、幂等和 DTO 命名规则。

## 1. JSON 命名

- 所有响应字段使用 camelCase：`agentId`、`actorUserId`、`nextCursor`、`hasMore`。
- 请求体保留现有字段（部分历史接口仍使用 `base_url` / `api_key`），迁移期由 handler 适配；新接口必须使用 camelCase。
- 时间使用 RFC3339（Go `time.Time` 默认序列化）。
- 不返回内部字段：派生的 `LastError`、`AttemptID`、密封密钥、prompt 原文、工具参数原文。

## 1.1 64 位消息 ID

- `msgId`、`replyMsgId`、`triggerMsgId` 和 citation `msgId` 是 64 位 Snowflake
  值，可能超过 JavaScript 的 `2^53` 安全整数范围。
- HTTP/protojson 和 Agent JSON 对这些字段一律返回十进制字符串；Web/JS
  客户端必须按字符串比较和存储，禁止经过 `Number()`。
- WebSocket 的 protobuf int64 在 JS 中会解码为 Long，客户端也必须转成精确
  字符串。
- ACK/已读回执以 `(topic, topic_seq)` 为权威定位键；客户端不需要回传
  `msg_id`。服务端从存储取 canonical id 生成 delivery receipt。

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
- 常用错误码：

| HTTP | code | 场景 |
| --- | --- | --- |
| 400 | `INVALID_ARGUMENT` | 参数、游标、审批动作非法 |
| 401 | `UNAUTHORIZED` | 缺少/无效 JWT |
| 403 | `FORBIDDEN` | 资源无权访问 |
| 404 | `NOT_FOUND` | Agent/Run/Approval 不存在 |
| 409 | `DRAFT_CONFLICT` | 草稿 revision 冲突 |
| 409 | `RUN_STATE` | Run 状态不允许该动作 |
| 409 | `APPROVAL_EXPIRED` | 审批已过期 |
| 409 | `APPROVAL_NOT_PENDING` | 审批已被处理/消费 |
| 409 | `IDEMPOTENCY_IN_PROGRESS` | 同 key 请求仍在执行 |
| 409 | `IDEMPOTENCY_MISMATCH` | 同 key 但请求体不同 |
| 500 | `INTERNAL` | 未分类内部错误 |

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

## 5. Agent DTO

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
  "draft": { "instruction": "...", "model": "...", "tools": [], "baseUrl": "", "hasApiKey": false, "maxTokens": 4096, "mcpBindings": [], "skills": [], "revision": 1 },
  "published": { "version": 1, "instruction": "...", "model": "...", "tools": [], "maxTokens": 4096, "createdAt": "..." }
}
```

`RunView` 由 domain 类型序列化：`id, eventId, agentId, agentVersion, sessionId, actorUserId, topic, msgId, topicSeq, status, errorCode, errorClass, attempts, leaseUntil, nextAttemptAt, replyMsgId, checkpointId, inputTokens, outputTokens, totalTokens, createdAt, startedAt, finishedAt`。

`ApprovalView`：`id, runId, toolCallId, tool, argsSummary, argsHash, approverId, status, expiresAt, decidedAt, decidedBy, consumedAt, createdAt, updatedAt`。`argsSummary` 是脱敏摘要，原始参数只在 checkpoint 中。

## 6. 审批状态机

```text
pending -> approved -> consumed
pending -> rejected -> consumed
pending -> expired  -> consumed（resume 时按拒绝处理）
```

- `approve/reject` 只在 `pending` 且 `expires_at > now()` 时成功；过期返回 `APPROVAL_EXPIRED`。
- resume 前原子消费；重复投递/双击不会再次执行写工具。
- 新增 `GET /v1/agent-approvals?status=pending` 供待审批列表和多端刷新。

## 7. Run 状态机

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

## 8. 管理接口

```text
GET  /v1/admin/agent-outbox/failed?limit=50
POST /v1/admin/agent-outbox/{id}/replay
GET  /v1/admin/gateways
```

- 仅平台管理员可访问（OpenFGA `platform:global#admin`；`AGENT_ADMIN_USER_IDS` 只用于启动时幂等 bootstrap）。
- failed 行不参与同 topic 排序，也不会自动重试；replay 将其恢复为 pending。
- `/v1/admin/gateways` 返回 Redis heartbeat registry 中仍存活的 gateway 节点、连接数、心跳时间、dispatch strategy 和 node TTL；Redis 不可用时返回 `degraded=true`。

## 9. 未包含在 openapi.yaml 的手写路由

`openapi.yaml` 由 `make api` 从 protobuf 生成，只覆盖 proto 定义的 HTTP 路由。以下路由在 `internal/server/http.go` 或业务 handler 中手工注册，不会出现在生成文件里；**不要手工编辑 `openapi.yaml`**。

| 路由 | 说明 |
| --- | --- |
| `POST /v1/files` | multipart 上传附件（JWT） |
| `GET /v1/files/{file_id}` | 下载附件（JWT + 归属校验） |
| `POST /v1/files/{file_id}/share` | 生成分享/引用信息 |
| `POST /v1/files/{file_id}/sign` | 生成短 TTL 媒体签名 URL |
| `GET /v1/media/{file_id}` | 用 `uid` / `exp` / `sig` 查询参数访问签名媒体，仍会复核访问权限 |
| `GET /v1/bot/me` | bot token 自检 |
| `POST /v1/bot/messages` | bot 发送消息（支持 `client_msg_id` 幂等） |
| `GET /v1/bot/messages/by-client-id/{clientMsgId}` | 按 client id 查询投递结果 |
| `GET /v1/bot/messages` | bot 历史消息 |
| `POST /v1/bot/streams` | 创建 ephemeral bot 流 |
| `POST /v1/bot/streams/{streamId}/chunks` | 追加流式片段 |
| `POST /v1/bot/streams/{streamId}/finalize` | 结束流并落成消息 |
| `DELETE /v1/bot/streams/{streamId}` | 中止流 |
| `GET /v1/admin/gateways` | 平台管理员查看 gateway registry |
| `GET /healthz` / `GET /readyz` | gateway 探针 |
| `GET /metrics` | Prometheus（可选 `OBSERVABILITY_METRICS_TOKEN`） |
| `GET /ws` | WebSocket 升级入口 |
| `/debug/pprof/*` | pprof（可选 token 或禁用） |

Bot 运行时路由的完整语义、签名和流式协议见 [`docs/bot-protocol.md`](bot-protocol.md)。
