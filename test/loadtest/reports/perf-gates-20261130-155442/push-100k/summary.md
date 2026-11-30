# Perf gate: push-100k

- Status: **fail**
- Group: 1000 members, 8 shards, target 100000 push/s
- Sent: 12000 (deficit 0%), active users: 1000
- Publish ACK ratio: 0%
- Expected fan-out: 100000.000/s; gateway push delta: 3755000
- Kafka lag after run: unknown

| Gate | Result |
| --- | --- |
| Sends complete | PASS |
| Publish ACKs | FAIL |
| Active users | PASS |
| Client failures | PASS |
| 100k/50k push schedule | PASS |
| Gateway fan-out | FAIL |
| Gateway publish ACK | FAIL |
| Msgworker processed | FAIL |
| Zero drops | PASS |
| Zero DLQ | PASS |
| Lag 0 | FAIL |
| Metrics present | PASS |

## Failures

- Kafka lag did not reach 0 after push-100k
- Kafka lag after push-100k is unknown
- publish ACK ratio 0% < 99.0%
- gateway push delta 3755000 < expected 12000000 * 0.98
- gateway publish/ACK delta 127 < sent 12000 * 0.98
- msgworker consumed/processed delta < sent 12000

Artifacts: `/home/fyerfyer/fyerfyer/Projects/nonoka-im/test/loadtest/reports/perf-gates-20261130-155442/push-100k/loadtest.log`, `/home/fyerfyer/fyerfyer/Projects/nonoka-im/test/loadtest/reports/perf-gates-20261130-155442/push-100k/loadtest/aggregate.json`, `/home/fyerfyer/fyerfyer/Projects/nonoka-im/test/loadtest/reports/perf-gates-20261130-155442/push-100k/metrics/`.
