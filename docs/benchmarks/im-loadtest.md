# IM 压测入口

完整 harness 说明在 [test/loadtest/README.md](../../test/loadtest/README.md)。这里只给最短路径。

## 1. 构建

```bash
make loadtest
# 或
go build -o bin/loadtest ./test/loadtest
```

## 2. 起栈

```bash
make demo-perf
```

`demo-perf` 是 lean 栈：2 gateway + N msgworker + nginx + PostgreSQL/Redis/Mongo/Kafka/OpenFGA，不启动 web/agent/bot/search/Jaeger。也可以用 `make demo` / `make demo-scale`，但结果会和 lean 栈不同。

## 3. 分开 setup 和测量

bcrypt/login 很吃 CPU。先只做 setup：

```bash
./bin/loadtest -setup-only -users 100 -tokens-out /tmp/nonoka-tokens-100.csv
```

再跑测量：

```bash
./bin/loadtest \
  -users 100 -msg-rate 1 -duration 60s -warmup 5s -cooldown 10s \
  -tokens-file /tmp/nonoka-tokens-100.csv \
  -base-url http://127.0.0.1:8000 -ws-url ws://127.0.0.1:8000/ws \
  -out test/loadtest/reports/p2p-100u-rate1.json
```

群聊：

```bash
./bin/loadtest \
  -users 100 -chat-mode group -msg-rate 1 -duration 60s -cooldown 10s \
  -tokens-file /tmp/nonoka-tokens-100.csv \
  -out test/loadtest/reports/group-100u-rate1.json
```

原始报告写入本地 `test/loadtest/reports/`，不随仓库提交；长期结果整理到 [reports/](reports/)。

## 4. 多进程 group

单个进程会先 CPU/连接饱和。用 `scripts/loadtest-group.sh`：

```bash
./scripts/loadtest-group.sh
USERS=1000 RATE=0.05 DURATION=60s SHARDS=4 REQUIRE_LAG_ZERO=1 \
  ./scripts/loadtest-group.sh
```

脚本会构建 `bin/loadtest`、setup tokens、创建 group、等 Kafka lag 0、并发跑 shard，并打印 per-shard + aggregate summary。

## 5. Gate

```bash
DURATION=30s WARMUP=5s COOLDOWN=10s SCENARIOS=ack-50k PROFILE=1 \
  ./scripts/perf-gates.sh
```

gate 场景、pass 标准和结果记录见 [perf-gates.md](perf-gates.md)。

## 6. 读结果

- 看 `summary.json`/`summary.md` 里的环境、offered rate、publish ACK、push/s、P95/P99、drops、DLQ、lag。
- group mode 的 `client total_pushed` 只覆盖本 shard 的 `client_msg_id`；gateway metrics 才是 fan-out 事实来源。
- 结果必须和 commit/宿主/durability profile 一起读；不要跨环境比较。
