# PgBouncer 与 PostgreSQL 连接预算

每个 Nonoka IM Go 进程都有自己的 `database/sql` pool。`max_open_conns` 是该进程的上限，不是预留；所有副本同时 burst 仍可能打满 PostgreSQL `max_connections`。先算总和，再决定是否需要 pooler。

用 `./scripts/db-budget.sh`（或 `make db-budget`）在不改 YAML 的情况下评估拓扑：

```bash
make db-budget
./scripts/db-budget.sh --msgworker 8 --agent-worker 2 --bot-worker 2
PGBOUNCER_INSTANCES=2 ./scripts/db-budget.sh --msgworker 16 --profile scale
```

脚本从 `configs/config.scale.yaml`（或 `--profile docker` 的 `config.docker.yaml`）、`configs/agent-worker.yaml`、`configs/bot-worker.yaml` 读取 `max_open_conns`。超过安全线退出 1，输入非法退出 2。

## 1. 直连公式

```text
app_total    = gateways * max_open_gateway
             + msgworkers * max_open_msgworker
             + agent_workers * max_open_agent
             + bot_workers * max_open_bot

safety_line  = POSTGRES_MAX_CONNECTIONS * safety_percent / 100
headroom    = safety_line - app_total - direct_admin_sessions
```

默认 safety percent 是 70。剩余 30% 留给 superuser reserved slots、迁移、`pg_dump`、监控、autovacuum 和连接 burst。刚好低于硬上限但超过安全线的拓扑仍然脆弱。

当前默认：

| 进程         | 配置                        | Pool | 副本 |  连接数 |
| ------------ | --------------------------- | ---: | ---: | ------: |
| gateway      | `configs/config.scale.yaml` |   50 |    2 |     100 |
| msgworker    | `configs/config.scale.yaml` |   50 |    3 |     150 |
| agent-worker | `configs/agent-worker.yaml` |   30 |    1 |      30 |
| bot-worker   | `configs/bot-worker.yaml`   |   30 |    1 |      30 |
| **总计**     |                             |      |      | **310** |

`POSTGRES_MAX_CONNECTIONS=500` 时安全线是 350。默认栈有 40 个安全余量、190 个硬上限余量。

msgworker 副本敏感度（2 gateway + 1 agent + 1 bot）：

| msgworkers | app total | 结果            |
| ---------: | --------: | --------------- |
|          3 |       310 | OK              |
|          4 |       360 | 超过 70% 安全线 |
|          7 |       510 | 超过 500 硬上限 |
|          8 |       560 | 超过 500 硬上限 |
|         16 |       960 | 超过 500 硬上限 |

选项：降低 `max_open_conns`、提高 `max_connections`（和宿主内存），或在前面加 PgBouncer。提高 `max_connections` 不是免费的：每个 backend 都吃内存并增加 contention。

## 2. PgBouncer server-pool 公式

PgBouncer 把应用 client 连接复用到更小的 server pool。限制按每个 pooler 实例计算：

```text
pair_ceiling  = min(default_pool_size + reserve_pool_size,
                    max_db_connections,        # 0 关闭该 cap
                    max_user_connections)      # 0 关闭该 cap

pooler_servers = pgbouncer_instances * pair_ceiling
total_servers  = pooler_servers
               + direct migrations
               + admin / monitoring / backup sessions

client_total  = app_total
client_limit  = pgbouncer_instances * max_client_conn
```

关键区别：

- `default_pool_size` 是每个 `(database, user)` pair 的池，不是全局限制。一个 `nonoka` 数据库 + 一个 `nonoka` 用户就是每个实例一个 pair。增加数据库/角色时，要乘以可能活跃的 pair 数。
- `reserve_pool_size` 是 `reserve_pool_timeout` 之后才用的额外余量；正常池是 `default_pool_size`，burst ceiling 是两者之和。
- `max_db_connections` 限制一个数据库跨用户；`max_user_connections` 限制一个用户跨数据库；两者都是 per pooler 实例。
- `max_client_conn` 限制 client socket，不是 PostgreSQL server 连接；应用 pool 可以远大于 server pool。
- `min_pool_size` 是 warm minimum，不是 cap。
- 迁移必须绕过 pooler：migration runner 需要 session-level advisory lock，transaction pooling 不能保证。一次性 `migrate` 和 admin session 计入 direct headroom。

Compose 默认（`default_pool_size=25`、`reserve_pool_size=10`、`max_db_connections=100`、`max_user_connections=100`）下，一个 pair 的 burst ceiling 是 35，硬上限 100。一个 pooler burst 时用 35 个 server 连接，两个用 70。只要 `35 * poolers` 相对 350 很小，就给 direct session 留了余量。

## 3. 八个应用副本

例：2 gateway + 4 msgworker + 1 agent-worker + 1 bot-worker。

```text
app_total = 2*50 + 4*50 + 1*30 + 1*30 = 360
safety    = 500 * 0.70                 = 350
```

直连比安全线多 10（仍低于 500 硬上限）。两种可接受修复：

1. 把 gateway/msgworker pool 降到 40：`2*40 + 4*40 + 30 + 30 = 350`，刚好在线上。
2. 保持 pool，加一个 PgBouncer：
   - client connections：`360 <= 1 * 1000`
   - server connections：`1 * min(25+10, 100, 100) = 35`
   - 安全线下 direct headroom：`350 - 35 = 315`

Pooler 版本在 burst 时保持应用延迟可预测，并给迁移/admin 留 direct slot；但单个 pooler 是单点。HA 需要第二个实例；两个用 70 个 server 连接。

## 4. 十六个应用副本

例：2 gateway + 12 msgworker + 1 agent-worker + 1 bot-worker。

```text
app_total = 2*50 + 12*50 + 1*30 + 1*30 = 760
```

比 500 硬上限多 260，所以直连不可行，不管安全线怎么算。用两个 PgBouncer：

```text
client_limit = 2 * 1000 = 2000
app clients  = 760 <= 2000              OK
server conns = 2 * 35 = 70              + direct migrations/admin
```

一个 pooler 也能接 760 个 client socket，但 pooler 重启期间需要两个保证可用性。如果 PgBouncer server pool 必须更小，降低 `default_pool_size`，而不是不看 PostgreSQL 内存/CPU 就提高 `max_db_connections`。

## 5. Pool 指标

`internal/metrics/dbpool` 暴露 process-local pool 状态：

| 指标                                         | 类型    | 含义                       |
| -------------------------------------------- | ------- | -------------------------- |
| `nonoka_db_pool_max_open_connections`        | gauge   | 配置的 `max_open_conns`    |
| `nonoka_db_pool_open_connections`            | gauge   | open 连接（in use + idle） |
| `nonoka_db_pool_in_use_connections`          | gauge   | 当前 checkout 的连接       |
| `nonoka_db_pool_idle_connections`            | gauge   | idle 连接                  |
| `nonoka_db_pool_wait_count_total`            | counter | 调用方等待连接的次数       |
| `nonoka_db_pool_wait_duration_seconds_total` | counter | 累计等待时间               |

Collector 可选且 nil-safe，默认不注册：

```go
dbpool.RegisterPoolMetrics(reg, sqlDB, "gateway")
```

`wait_count_total` 上升，或 `in_use_connections` 长期等于 `max_open_connections`，说明进程 pool 先成为瓶颈，而不是 PostgreSQL 本身。把 `open_connections` 总和与 `pg_stat_activity`、PgBouncer `SHOW POOLS` 对比。

## 6. Transaction pooling 与 prepared statements

参考配置使用 `pool_mode = transaction` + `max_prepared_statements = 200`（PgBouncer >= 1.21 会按 server connection 跟踪协议级 prepared statement）。pgx/GORM 保持开启。

如果驱动通过 pooler 报 duplicate/missing prepared statement：

1. 确认 PgBouncer >= 1.21，且 `max_prepared_statements` 非 0。
2. 仍不行时，在应用 DSN 加：

```text
default_query_exec_mode=exec
```

`exec` 使用 unnamed statement，不保留 server-side prepared statement cache，因此与 transaction pooling 兼容。Session pooling 是最后手段：兼容所有驱动，但放弃大部分 multiplexing 收益。
