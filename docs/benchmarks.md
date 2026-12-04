# Benchmarks

This page describes how Nonoka IM benchmarks are run and where the existing
reports live. It deliberately does **not** restate numbers: results depend on
the host, container limits, durability profile and commit, and must be read
from the raw report that recorded them.

## Methodology

1. **State the question.** Fan-out throughput, ACK latency, Agent run latency
   and PostgreSQL queue throughput are different measurements; do not mix them
   in one table.
2. **Record the environment.** Commit, host CPU/memory/disk, container CPU
   limits, Kafka partitions/replication factor, MongoDB topology and write
   concern, search enabled/disabled, and the number of gateway/msgworker/agent
   replicas. A result without this metadata is not comparable.
3. **Register users outside the measured window.** `bin/loadtest -setup-only`
   and Agent setup phases perform bcrypt login and database setup; keeping them
   out of the run prevents setup CPU from contaminating latency.
4. **Warm up, measure, then drain.** Use a warmup window, a fixed measured
   window and a cooldown long enough for Kafka lag and receipts to reach zero.
5. **Keep the load generator outside the service budget.** Run `bin/loadtest`
   or `cmd/agent-load` on the host, not inside a gateway/msgworker container,
   and leave CPU headroom for the generator itself.
6. **Capture server evidence.** Save `/metrics` snapshots, Kafka consumer lag,
   MongoDB `serverStatus`, and `pprof`/cgroup data when the run is intended for
   tuning. `PROFILE=1 ./scripts/perf-gates.sh` collects the latter.
7. **Publish raw reports.** Keep the JSON/CSV and a short `summary.md` together;
   a hand-written number without the underlying report is not evidence.

Latency percentiles from multiple load-generator shards are not merged
statistically: the group harness reports the maximum shard p95/p99 as a
conservative upper bound. Push counters are per client process and only cover
that process's own messages.

## Harnesses

| Tool | Purpose |
| --- | --- |
| `test/loadtest` (`bin/loadtest`, `make loadtest`) | Raw protocol or `pkg/sdk` WebSocket load generator; P2P ring and group modes, token reuse and multi-process group shards. See [`test/loadtest/README.md`](../test/loadtest/README.md). |
| `scripts/loadtest-baseline.sh` | Standard P2P/group matrix against an already-running stack; writes JSON reports. |
| `scripts/loadtest-group.sh` | Multi-process group run with token setup, optional Kafka lag gate and aggregate summary. |
| `scripts/perf-gates.sh` | 1000-member group fan-out and ACK gates on the lean `make demo-perf` stack; emits `summary.json`/`summary.md` and raw snapshots. |
| `cmd/agent-load` + `scripts/agent-replica-matrix.sh` | Agent end-to-end latency while varying `agent-worker` replicas; see [`docs/agent-loadtest.md`](agent-loadtest.md). |
| `scripts/agent-perf.sh` / `cmd/agent-bench` | Agent queue/claim microbenchmarks and probe baselines. |
| `cmd/mongo-bench` | P2P inbox write benchmark with majority writes. |
| `scripts/fault-kafka.sh` | Kafka broker fault drill against the 3-broker `kafka-ha.yml` lab. |
| `scripts/db-budget.sh` (`make db-budget`) | Connection-budget calculator, not a throughput benchmark. |

Run the server stack and the load generator from the same commit. Build the
generator with `make loadtest` (or `go build ./test/loadtest`) before a run.

## Existing reports

| Report | Scope / status |
| --- | --- |
| [`test/loadtest/PERFORMANCE_REPORT_2026-11.md`](../test/loadtest/PERFORMANCE_REPORT_2026-11.md) | P2P/group baseline on a single 12 vCPU host; documents both the non-durable lab profile and the majority/`acks=all` cluster profile. Useful for relative changes and bottleneck locations, not production capacity. |
| [`test/loadtest/reports/agent-matrix-20261203-060930/summary.md`](../test/loadtest/reports/agent-matrix-20261203-060930/summary.md) | Clean 2/4/8 matrix with pre/post lag and queue-drain gates, counter-only delta checks and 64 partitions. 32 users at 0.5 msg/s (16 offered/s) is below saturation; use it for latency/isolation, not a capacity ceiling. |
| [`test/loadtest/reports/cluster-final/`](../test/loadtest/reports/cluster-final/) | Raw cluster-benchmark JSON for P2P and group scenarios. Check each file's embedded environment before comparing. |
| [`test/loadtest/reports/perf-gates-20261130-155442/`](../test/loadtest/reports/perf-gates-20261130-155442/) and `perf-gates-20261201-002136/` | Raw perf-gate snapshots. |
| [`test/loadtest/reports/perf-gates-20261203-153404/`](../test/loadtest/reports/perf-gates-20261203-153404/) | Current-release revalidation: `ack-50k` and `ack-100k` passed with zero drops/DLQ/lag; no profiling or cgroup snapshot. |
| [`test/loadtest/reports/multiworker-20261203/`](../test/loadtest/reports/multiworker-20261203/) | 2 gateways + 3 msgworkers: 200-member group fan-out/ACK, P2P multi-topic distribution, and msgworker stop/rebalance during load. |
| [`test/loadtest/reports/perf-gates-20261203-195022/`](../test/loadtest/reports/perf-gates-20261203-195022/) | 30 s post-hardening `ack-50k` smoke after gateway admission/ACK limits; 58.4k gateway push/s, 100% ACK, zero drops/DLQ/lag. Not a capacity run. |
| [`test/loadtest/reports/perf-gates-20261203-232200/`](../test/loadtest/reports/perf-gates-20261203-232200/) | 30 s post-P0 smoke (`ack-50k` 58,450 push/s) plus P2P 300 users @1 msg/s; 100% ACK after drain, zero drops/DLQ/lag. Local lab regression check, not a capacity run. |
| [`test/loadtest/reports/perf-gates-20261204-091434/`](../test/loadtest/reports/perf-gates-20261204-091434/) | 30 s final release revalidation after all audit fixes (including agent/bot group-read wiring): 1000-member `ack-50k` passed with 100% publish ACK, 1,753,500 fan-out pushes, zero drops/DLQ/lag. |
| [`docs/perf-gates-2026-12.md`](perf-gates-2026-12.md) | Current gate runbook with the measured 2026-12-01 `ack-50k`/`ack-100k` reference run; unmeasured drills are marked `not measured`. |
| [`docs/history/agent-concurrency-2026-12.md`](history/agent-concurrency-2026-12.md) | Historical Agent queue/concurrency probe notes. |
| [`docs/history/performance-report-2026-06.md`](history/performance-report-2026-06.md) | June 2026 single-node baseline, moved out of `test/loadtest/` during release cleanup. Superseded by the 2026-11 report; keep only for historical context. |

Older unstructured JSON files under `test/loadtest/reports/` are local
experiment artifacts, not curated results. The remaining tracked root-level
`*_metrics.txt` and `loadtest_*.json` files are historical snapshots too; use
the directories listed above when you need a report that includes its
environment and summary. The stale 2026-06 `pprof` captures and a contaminated
agent replica matrix were removed during release cleanup instead of being
cited as evidence.

## Reporting a new result

Create `test/loadtest/reports/<topic>-<YYYYMMDD-HHMMSS>/` with:

- `environment.txt` — commit, host, container limits, Kafka/Mongo settings;
- the raw `*.json` reports;
- `summary.md` — the question, scenario table, pass/fail against a gate and
  links to the raw files;
- optional `metrics/` and `profiles/` snapshots.

Link the directory from this page only after checking that the profile and
results are consistent.
