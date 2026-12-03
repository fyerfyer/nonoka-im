# Agent replica matrix — 2026-12-03T06:15:03Z

- Stack: `docker compose -f docker-compose.scale.yml` (project `nonoka-im-scale`)
- Agent runtime: fake (no model call), delay `150ms`
- Kafka `agent-events` partitions: `64`
- Users/rate/window: `32` users @ `0.5` msg/s/user, `30s` measured,
  `5s` warmup, `5s` cooldown
- Agent topology: `-hot-agents 0 -agents 0`
- Gateways: `ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws`
- Base URL: `http://127.0.0.1:18000`
- Isolation: pre- and post-window gates wait for Kafka lag 0 and `agent_runs`
  to drain. Worker counters below are after-before deltas, not cumulative
  process totals.

> **These are local lab numbers, not a production SLA.** The fake runtime,
> Docker Desktop/CE networking, a shared host CPU, and a single load-generator
> process all affect the result. Compare rows from the same run only.

## Results

| replicas | partitions | offered/s | sent | completed | failed | cancelled | send errors | timed out | pending | throughput/s | send p50/p95 ms | e2e p50/p95/p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 64 | 16.0 | 480 | 480 | 0 | 0 | 0 | 0 | 7 | 16.00 | 41.6/138.8 | 370.0/785.6/925.6 |
| 4 | 64 | 16.0 | 480 | 480 | 0 | 0 | 0 | 0 | 6 | 16.00 | 36.2/139.5 | 370.3/575.3/873.2 |
| 8 | 64 | 16.0 | 480 | 480 | 0 | 0 | 0 | 0 | 4 | 15.87 | 48.8/166.6 | 352.9/579.6/682.1 |

## Server-side deltas (after - before)

Counters and histograms are deltas between the pre- and post-window scrapes.
The raw after scrape is kept for debugging and is never treated as this
combination's work.

| replicas | partitions | queue before q/r/w | queue at end q/r/w | oldest at end s | queue after drain q/r | runs executed | dispatch ok | claim batches | claim mean ms | run mean ms | queue wait mean ms | event age mean ms | outbox age mean ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 64 | 0/0/0 | 0/0/0 | 0.000 | 0/0/0 | 560 | 560 | 396 | 11.79 | 220.34 | 57.24 | 637.48 | 102.83 |
| 4 | 64 | 0/0/0 | 0/0/0 | 0.000 | 0/0/0 | 560 | 560 | 472 | 11.59 | 221.07 | 61.69 | 836.77 | 266.41 |
| 8 | 64 | 0/0/0 | 0/0/0 | 0.000 | 0/0/0 | 560 | 560 | 538 | 9.38 | 205.35 | 43.78 | 639.88 | 89.92 |

Metrics scrapes are split before/after for agent-worker and msgworker;
the deltas are in `replicas-<n>-partitions-<p>-metrics-delta.json`.
Queue snapshots are in `...-queue-before.txt`, `...-queue-at-end.txt` and
`...-queue-after.txt`; the post-window gate only succeeds when queued and
running both reach zero.
The Kafka consumer-group dump is captured after the post-window drain.
