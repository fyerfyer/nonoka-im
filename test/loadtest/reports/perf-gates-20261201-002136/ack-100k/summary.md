# Perf gate: ack-100k

- Status: **pass**
- Group: 1000 members, 8 shards, target 100000 push/s
- Sent: 3000 (deficit 0%), active users: 1000
- Publish ACK ratio: 100%
- Expected fan-out: 100000.000/s; gateway push delta: 3506898
- Kafka lag after run: 0

| Gate | Result |
| --- | --- |
| Sends complete | PASS |
| Publish ACKs | PASS |
| Active users | PASS |
| Client failures | PASS |
| 100k/50k push schedule | PASS |
| Gateway fan-out | PASS |
| Gateway publish ACK | PASS |
| Msgworker processed | PASS |
| Zero drops | PASS |
| Zero DLQ | PASS |
| Lag 0 | PASS |
| Metrics present | PASS |

Artifacts: `/home/fyerfyer/fyerfyer/Projects/nonoka-im/test/loadtest/reports/perf-gates-20261201-002136/ack-100k/loadtest.log`, `/home/fyerfyer/fyerfyer/Projects/nonoka-im/test/loadtest/reports/perf-gates-20261201-002136/ack-100k/loadtest/aggregate.json`, `/home/fyerfyer/fyerfyer/Projects/nonoka-im/test/loadtest/reports/perf-gates-20261201-002136/ack-100k/metrics/`.
