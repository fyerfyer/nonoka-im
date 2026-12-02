# PgBouncer sizing and PostgreSQL connection budget

Every Nonoka IM Go process owns a `database/sql` pool. `max_open_conns` is an
upper bound for that process, not a reservation, but simultaneous bursts across
all replicas can still exhaust PostgreSQL `max_connections`. Size the sum, then
decide whether the database needs a pooler.

Use `./scripts/db-budget.sh` (or `make db-budget`) to evaluate a topology
without editing YAML:

```bash
make db-budget
./scripts/db-budget.sh --msgworker 8 --agent-worker 2 --bot-worker 2
PGBOUNCER_INSTANCES=2 ./scripts/db-budget.sh --msgworker 16 --profile scale
```

The script parses `max_open_conns` from `configs/config.scale.yaml` (or
`configs/config.docker.yaml` with `--profile docker`), `configs/agent-worker.yaml`
and `configs/bot-worker.yaml`. It exits `1` when the total is above the safety
line and `2` on invalid input.

## Direct-pool formula

```text
app_total    = gateways * max_open_gateway
             + msgworkers * max_open_msgworker
             + agent_workers * max_open_agent
             + bot_workers * max_open_bot

safety_line  = POSTGRES_MAX_CONNECTIONS * safety_percent / 100
headroom    = safety_line - app_total - direct_admin_sessions
```

The default safety percent is 70. The remaining 30% covers superuser-reserved
slots, migrations, `pg_dump`, monitoring, autovacuum and connection bursts. A
topology that fits the hard limit but exceeds the safety line is still fragile.

Current defaults:

| Process | Config | Pool | Replicas | Connections |
| --- | --- | ---: | ---: | ---: |
| gateway | `configs/config.scale.yaml` | 50 | 2 | 100 |
| msgworker | `configs/config.scale.yaml` | 50 | 3 | 150 |
| agent-worker | `configs/agent-worker.yaml` | 30 | 1 | 30 |
| bot-worker | `configs/bot-worker.yaml` | 30 | 1 | 30 |
| **Total** | | | | **310** |

With `POSTGRES_MAX_CONNECTIONS=500`, the safety line is 350. The default stack
has 40 connections of safety headroom and 190 connections of hard-limit
headroom.

Sensitivity to msgworker replicas (2 gateways + 1 agent + 1 bot worker):

| msgworkers | app total | result |
| ---: | ---: | --- |
| 3 | 310 | OK |
| 4 | 360 | over the 70% safety line |
| 7 | 510 | over the 500 hard limit |
| 8 | 560 | over the 500 hard limit |
| 16 | 960 | over the 500 hard limit |

Options are to lower `max_open_conns`, raise `max_connections` (and host
memory), or put PgBouncer in front. Raising `max_connections` is not free:
each backend consumes memory and adds contention.

## PgBouncer server-pool formula

PgBouncer multiplexes application client connections onto a smaller server
pool. Its limits apply per pooler instance:

```text
pair_ceiling  = min(default_pool_size + reserve_pool_size,
                    max_db_connections,        # 0 disables this cap
                    max_user_connections)      # 0 disables this cap

pooler_servers = pgbouncer_instances * pair_ceiling
total_servers  = pooler_servers
               + direct migrations
               + admin / monitoring / backup sessions

client_total  = app_total
client_limit  = pgbouncer_instances * max_client_conn
```

Important distinctions:

- `default_pool_size` is per `(database, user)` pair, not a global limit. One
  `nonoka` database and one `nonoka` user is one pair per instance. If you add
  databases or roles, multiply the ceiling by the number of pairs that can be
  active.
- `reserve_pool_size` is additional headroom used after
  `reserve_pool_timeout`, so the normal pool is `default_pool_size` and the
  burst ceiling is `default_pool_size + reserve_pool_size`.
- `max_db_connections` caps one database across users; `max_user_connections`
  caps one user across databases. Both are per pooler instance.
- `max_client_conn` limits client sockets, not PostgreSQL server connections.
  Application pools may be much larger than the server pool.
- `min_pool_size` is a warm minimum, not a cap.
- Migrations must bypass the pooler: the migration runner pins a session-level
  advisory lock, which transaction pooling cannot guarantee. Count the one-shot
  `migrate` service and admin sessions against direct headroom.

With the compose defaults (`default_pool_size=25`, `reserve_pool_size=10`,
`max_db_connections=100`, `max_user_connections=100`), one pair has a 35
connection burst ceiling and a 100 connection hard cap. One pooler uses 35
server connections under burst; two use 70. The safety line leaves room for
direct sessions as long as `35 * poolers` is small relative to 350.

## Eight application replicas

Example: 2 gateways + 4 msgworkers + 1 agent-worker + 1 bot-worker.

```text
app_total = 2*50 + 4*50 + 1*30 + 1*30 = 360
safety    = 500 * 0.70                 = 350
```

The direct topology is 10 connections over the safety line (still below the
500 hard limit). Two acceptable fixes:

1. Lower gateway and msgworker pools to 40:
   `2*40 + 4*40 + 30 + 30 = 350`, exactly at the line.
2. Keep the pools and add one PgBouncer:
   - client connections: `360 <= 1 * 1000`
   - server connections: `1 * min(25+10, 100, 100) = 35`
   - direct headroom under the safety line: `350 - 35 = 315`

The pooler version keeps application latency predictable during a burst and
leaves the direct slots for migrations and admin work, but one pooler is a
single point of failure. Add a second instance for HA; two use 70 server
connections.

## Sixteen application replicas

Example: 2 gateways + 12 msgworkers + 1 agent-worker + 1 bot-worker.

```text
app_total = 2*50 + 12*50 + 1*30 + 1*30 = 760
```

This is 260 connections above the 500 hard limit, so direct connections are not
viable regardless of the safety line. With two PgBouncer instances:

```text
client_limit = 2 * 1000 = 2000
app clients  = 760 <= 2000              OK
server conns = 2 * 35 = 70              + direct migrations/admin
```

Even one pooler can accept the 760 client sockets, but two are required for
availability during a pooler restart. If the PgBouncer server pool has to be
smaller, lower `default_pool_size` rather than raising
`max_db_connections` without checking PostgreSQL memory and CPU.

## Pool metrics

`internal/metrics/dbpool` exposes the process-local pool state:

| Metric | Type | Meaning |
| --- | --- | --- |
| `nonoka_db_pool_max_open_connections` | gauge | Configured `max_open_conns`. |
| `nonoka_db_pool_open_connections` | gauge | Open connections (in use + idle). |
| `nonoka_db_pool_in_use_connections` | gauge | Connections currently checked out. |
| `nonoka_db_pool_idle_connections` | gauge | Idle connections. |
| `nonoka_db_pool_wait_count_total` | counter | Times a caller waited for a connection. |
| `nonoka_db_pool_wait_duration_seconds_total` | counter | Cumulative wait time. |

The collector is optional and nil-safe; it is not registered by default:

```go
dbpool.RegisterPoolMetrics(reg, sqlDB, "gateway")
```

A rising `wait_count_total`, or `in_use_connections` sitting at
`max_open_connections`, means the process pool is the bottleneck before
PostgreSQL itself is. Compare the sum of `open_connections` with
`pg_stat_activity` and the PgBouncer `SHOW POOLS` output.

## Transaction pooling and prepared statements

The reference configuration uses `pool_mode = transaction` with
`max_prepared_statements = 200` (PgBouncer >= 1.21 tracks protocol-level
prepared statements per server connection). Keep it enabled for pgx/GORM.

If a driver reports duplicate or missing prepared statements through the
pooler, first confirm PgBouncer is at least 1.21 and that
`max_prepared_statements` is non-zero. If the driver still cannot use named
statements, add the pgx fallback to the application DSN:

```text
default_query_exec_mode=exec
```

`exec` uses unnamed statements and does not keep a server-side prepared
statement cache, so it is safe with transaction pooling. Session pooling is the
last resort: it works with any driver but gives up most of the multiplexing
benefit.
