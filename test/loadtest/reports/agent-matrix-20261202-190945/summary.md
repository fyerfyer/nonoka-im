# Agent replica matrix — 2026-12-02T11:19:29Z

- Stack: `docker compose -f docker-compose.scale.yml` (project `nonoka-im-scale`)
- Agent runtime: fake (no model call), delay `150ms`
- Kafka `agent-events` partitions: `64`
- Users/rate/window: `32` users @ `1` msg/s/user, `15s` measured,
  `3s` warmup, `40s` cooldown
- Agent topology: `-hot-agents 0 -agents 0`
- Gateways: `ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws`
- Base URL: `http://127.0.0.1:18000`

> **These are local lab numbers, not a production SLA.** The fake runtime,
> Docker Desktop/CE networking, a shared host CPU, and a single load-generator
> process all affect the result. Compare rows from the same run only.

## Results

| replicas | partitions | offered/s | sent | completed | failed | cancelled | send errors | timed out | pending | throughput/s | send p50/p95 ms | e2e p50/p95/p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 64 | 32.0 | 384 | 384 | 0 | 0 | 0 | 0 | 347 | 24.73 | 679.1/1829.0 | 24364.2/34019.1/34350.2 |
| 4 | 64 | 32.0 | 425 | 425 | 0 | 0 | 0 | 0 | 425 | 27.23 | 611.3/1380.2 | 29228.5/38012.5/38700.2 |
| 8 | 64 | 32.0 | 431 | 412 | 0 | 0 | 0 | 19 | 431 | 26.45 | 646.5/1180.7 | 29347.0/39762.8/41204.7 |

Metrics and consumer-group dumps are stored next to each JSON report:

- \`replicas-2-partitions-64.log\`
- \`replicas-2-partitions-64-metrics-*.txt\` (raw \`/metrics\` per worker)
- \`replicas-2-partitions-64-consumer-group.txt\`
- \`replicas-4-partitions-64.log\`
- \`replicas-4-partitions-64-metrics-*.txt\` (raw \`/metrics\` per worker)
- \`replicas-4-partitions-64-consumer-group.txt\`
- \`replicas-8-partitions-64.log\`
- \`replicas-8-partitions-64-metrics-*.txt\` (raw \`/metrics\` per worker)
- \`replicas-8-partitions-64-consumer-group.txt\`
