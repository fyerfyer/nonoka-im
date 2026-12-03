# Nonoka IM perf gates

- Generated: 2026-12-03T07:40:14Z
- Stack: http://127.0.0.1:18000 (gateways: ws://127.0.0.1:18000/ws)
- Consumer group: `msgworker-group`

| Scenario | Status | Target push/s | Expected push/s | Gateway push/s | Sent | ACK ratio | Lag |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| ack-100k | pass | 100000 | 100000 | 108059.708 | 12000 | 99.483% | 0 |
| ack-50k | pass | 50000 | 50000 | 54275 | 6000 | 100% | 0 |

ACK throughput is inferred from the scheduled group fan-out when AUTO_ACK=1;
Nonoka exposes receipt/drop counters but no dedicated inbound-notify-ACK counter.

See each scenario directory for its loadtest log, per-shard JSON, aggregate and
before/after Prometheus snapshots.
