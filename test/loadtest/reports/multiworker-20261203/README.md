# Multi-worker validation — 2026-12-03

Stack: `make demo-scale` (2 gateways, 3 msgworkers, nginx, 12 Kafka partitions, 3-node MongoDB majority). Host: 12 vCPU / 16 GiB. Load generator: `bin/loadtest` outside the stack. All runs used `pass123456` test users.

## Group fan-out + ACK (single 200-member topic)

```bash
USERS=200 RATE=0.5 DURATION=30s WARMUP=5s COOLDOWN=8s SHARDS=4 AUTO_ACK=1 \
REQUIRE_LAG_ZERO=1 OUT_DIR=test/loadtest/reports/multiworker-20261203/group-200u \
./scripts/loadtest-group.sh
```

- 3000/3000 sends, 100% ACK, 100% receipts, 0 send/connect/auth failures.
- 150,000 pushes for originated client IDs; ACK p99 104 ms, push p99 334 ms, receipt p99 356 ms (max across shards; conservative).
- Kafka `msgworker-group` lag 0 after the run; no drop/DLQ counters.
- A group topic has one Kafka key, so one msgworker owns all partitions for that topic while the other replicas stay ready. This is expected; multi-topic distribution is covered by the P2P run below.

## P2P multi-topic distribution (200 users)

```bash
./bin/loadtest -base-url http://127.0.0.1:18000 \
  -gateways ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws \
  -tokens-file /tmp/nonoka-loadtest-group/tokens-200.csv \
  -chat-mode p2p -msg-rate 0.5 -duration 30s -cooldown 8s -auto-ack \
  -out test/loadtest/reports/multiworker-20261203/p2p-200u.json
```

- 1500 sends at 50 msg/s, 0 send/connect/auth failures, 100% ACK and 100% receipts after cooldown.
- Message-processed deltas over the run: msgworker-1 +432, msgworker-2 +560, msgworker-3 +608 (all three replicas participated).
- No push/receipt drop, failure or DLQ counters; consumer lag 0.

## Msgworker failover during load

One msgworker was stopped 15 s into a 60 s P2P run, then the Kafka consumer group was allowed to rebalance.

- 1200/1200 sends ACKed, 0 client failures; ACK p99 20 ms.
- Push p99 144 ms, max 1.19 s during rebalance; receipts 100%.
- Lag returned to 0 within 1 s after the load; no drop/DLQ counters.
- The stopped replica was restarted and became healthy again.

Raw load report: `msgworker-failover.json`.

## Caveat

These are single-host lab runs, not a production SLA. They validate replica distribution, rebalance and the drop/lag gates; they are not a saturation capacity curve. See `docs/benchmarks/README.md` and `docs/benchmarks/agent-loadtest.md` for the more controlled agent matrix and perf gates.
