# Nonoka IM perf gates

- Generated: 2026-11-30T07:59:47Z
- Stack: http://127.0.0.1:18000 (gateways: ws://127.0.0.1:18000/ws)
- Consumer group: `msgworker-group`

| Scenario | Status | Target push/s | Expected push/s | Gateway push/s | Sent | ACK ratio | Lag |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| push-100k | fail | 100000 | 100000 | 31291.667 | 12000 | 0% | unknown |

ACK throughput is inferred from the scheduled group fan-out when AUTO_ACK=1;
Nonoka exposes receipt/drop counters but no dedicated inbound-notify-ACK counter.

See each scenario directory for its loadtest log, per-shard JSON, aggregate and
before/after Prometheus snapshots.
