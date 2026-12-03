# Perf gate: ack-50k

- Status: **pass**
- Group: 1000 members, 8 shards, target 50000 push/s
- Sent: 6000 (deficit 0%), active users: 1000
- Publish ACK ratio: 100%
- Expected fan-out: 50000.000/s; gateway push delta: 6513000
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

Artifacts: `/tmp/nonoka-perf-gate-final-20261203-153404/ack-50k/loadtest.log`, `/tmp/nonoka-perf-gate-final-20261203-153404/ack-50k/loadtest/aggregate.json`, `/tmp/nonoka-perf-gate-final-20261203-153404/ack-50k/metrics/`.
