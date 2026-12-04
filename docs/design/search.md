# 消息搜索后端

> Status: current。搜索 API 对客户端稳定；服务端可以在 MongoDB、Meilisearch 或自定义 `SearchIndex` 之间切换。

```text
GET /v1/message/search?topic=...&query=...
```

SDK 和 Web 客户端只调用这个 API，不需要知道后端是 MongoDB、Meilisearch 还是自定义适配器。

## 1. 配置

```yaml
search:
  enabled: true
  backend: mongo # mongo | meilisearch
  url: "" # meilisearch 必填
  index: messages
  timeout: 5s
  max_content_bytes: 16384
  relay_interval: 1s
  relay_batch_size: 32
```

环境变量覆盖：

```text
SEARCH_BACKEND=mongo|meilisearch
MEILISEARCH_URL=http://meilisearch:7700
MEILISEARCH_API_KEY=...
MEILISEARCH_INDEX=messages
```

`backend` 为空时推断：有 Meilisearch URL 就选 `meilisearch`，否则 `mongo`。`search.enabled=false` 时搜索 API 返回 `SEARCH_UNAVAILABLE`，Agent 不暴露 `search_messages`，IM 收发不受影响。

## 2. MongoDB fallback（默认，零额外依赖）

`internal/im/search/mongo.go` 查询现有的 `messages` / `inboxes` collection：

- 按 `topic`、`sender_id`、时间范围和 `msg_type`（has_file）过滤；
- 对 `content_text` 做大小写不敏感的子串匹配；
- 按 `msg_id` 去重 P2P inbox 副本。

`messages_topic_time` / `inbox_topic_time` 索引服务这个查询形状（topic equality + timestamp sort）。它们只在该后端启用时于启动阶段创建；关闭搜索或切换 Meilisearch 不会自动删除已有索引。如果写放大有影响，切换后手动删除：

```javascript
db.messages.dropIndex("messages_topic_time");
db.inboxes.dropIndex("inbox_topic_time");
```

这个后端适合小/中型自托管部署。大规模语料请用 Meilisearch。历史消息回填：

```bash
make search-reindex
```

Mongo 后端会填充 `content_text`；Meilisearch 后端会重建远程索引。

## 3. Meilisearch

设置 `backend: meilisearch` 和 `MEILISEARCH_URL`。消息写入在同一个 MongoDB 事务中入队 durable `search_index_outbox` task；`msgworker` relay 带重试地应用 upsert/delete。API 在查询 Meilisearch 前先授权 topic，并且始终应用精确 `topic` filter。

搜索失败与消息写路径隔离；relay 失败会重试并暴露 `nonoka_search_index_*` 指标。索引重建用 `cmd/search-index`。

## 4. 自定义适配器

服务端扩展点是 `internal/im/app.SearchIndex`：

```go
type SearchIndex interface {
    Search(ctx context.Context, topic, query string, filter domain.SearchFilter, limit, offset int) ([]domain.SearchHit, bool, error)
    Healthy(ctx context.Context) error
}
```

自定义实现可以放在自己的 package：

```go
type MySearch struct{ /* client, credentials */ }

func (s *MySearch) Search(ctx context.Context, topic, query string, filter domain.SearchFilter, limit, offset int) ([]domain.SearchHit, bool, error) {
    // 1. 强制精确 topic，绝不扩大范围
    // 2. 在 limit 前应用 sender/time/has_file 过滤
    // 3. 返回 msg_id, topic, topic_seq, sender_id, timestamp, msg_type, has_file, snippet
}

func (s *MySearch) Healthy(context.Context) error { return nil }
```

然后在 composition root 替换 provider：

- `cmd/nonoka-im/wire.go` 的 `provideSearchIndex`
- `cmd/agent-worker/main.go` 的 `search.NewIndex`

不要在 handler 里直接 new 后端；保持依赖注入。

对于非 Go 后端，一个后续选项是定义小型 HTTP search protocol，然后实现 `HTTPSearchIndex`。公共 Search API 和 SDK 不变。

## 5. 自定义后端的索引

MongoDB 使用随消息写入的 `content_text` 投影。Meilisearch 使用 transactional `search_index_outbox`。自定义后端如果需要自己的远程索引，必须：

1. 消费同一个 outbox（推荐），或
2. 提供自己的 durable indexer 和 rebuild command。

不要绕过授权边界索引：搜索 API 先授权 `topic`，每个后端都必须保留精确 topic filter。

## 6. SDK

```go
result, err := client.Messages.Search(ctx, sdk.SearchRequest{
    Topic: "p2p_1_2",
    Query: "incident",
    SenderID: 0,
    Since:    0,
    Until:    0,
    HasFile:  false,
    Limit:    20,
})
```

没有搜索后端时返回 `ErrSearchUnavailable`。
