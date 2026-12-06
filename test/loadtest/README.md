# Load test harness (`bin/loadtest`)

> 文档索引见 [`docs/benchmarks/im-loadtest.md`](../../docs/benchmarks/im-loadtest.md) 和 [`docs/benchmarks/README.md`](../../docs/benchmarks/README.md)。本文是 harness 的完整使用说明。

Raw runs are written under [`reports/`](reports/README.md), which is local-only and not committed; curated results live in [`docs/benchmarks/reports/`](../../docs/benchmarks/reports/).

WebSocket load generator for Nonoka IM. It registers/logs in users over HTTP, connects them to one or more gateways, sends messages in a ring at a fixed per-user rate, and reports ACK / push / send-receipt counts and latencies.

By default sends use a **smooth absolute-deadline scheduler**: each user's first send is spread across one interval using a global phase (`phase = interval * originalTokenIndex / totalUsers`) and missed ticks are skipped instead of bursted. Use `-smooth=false` only to reproduce the legacy per-user ticker for comparison.

Group runs can be split across multiple processes with `-shard-index` / `-shard-count` and a shared `-group-topic`; see [Multi-process group runs](#multi-process-group-runs).

Two client implementations are available:

| `-mode` | Path | Use |
| --- | --- | --- |
| `raw` (default) | bare WebSocket + protobuf packets | Measures the protocol/gateway directly with minimal client overhead. |
| `sdk` | `pkg/sdk` (HTTP + WS + realtime events) | Measures the public Go SDK path. Adds `-sdk-pipeline`, `-sdk-inflight`, `-reconnect-every`, `-reconnect-users`. |

## Build

```bash
go build -o bin/loadtest ./test/loadtest
# or
make loadtest
```

## Local binary prerequisites

When running the binaries directly (not via `make demo`), both the Gateway and MsgWorker must use the same internal token; the Gateway fails closed otherwise:

```bash
export INTERNAL_PUSH_TOKEN=loadtest-internal
export AGENT_SECRET_KEY=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa   # >=32 bytes
export BOT_SECRET_KEY=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
export OPENFGA_API_URL=http://127.0.0.1:8081
export OPENFGA_API_TOKEN=nonoka-openfga-test-key
export OPENFGA_AUTO_BOOTSTRAP=true
```

Start `make test-deps-up`, create `im-messages` (or set `KAFKA_ENSURE_TOPICS=true` on the msgworker), and start the Gateway before the MsgWorker. The loadtest config already ignores Mongo replica-set discovery with `directConnection=true`.

## Quick start (tokens separate from measurement)

bcrypt and login are CPU-heavy. Register once with `-setup-only`, then run the load test with `-tokens-file` so setup work does not contend with the gateway / msgworker during the measured window.

```bash
# 1. Register/login 100 users and save userID,token pairs (no WebSocket/load).
./bin/loadtest -setup-only -users 100 -tokens-out /tmp/nonoka-tokens-100.csv

# 2. Measured P2P run using the saved tokens.
./bin/loadtest \
  -users 100 -msg-rate 1 -duration 60s -warmup 5s -cooldown 10s \
  -tokens-file /tmp/nonoka-tokens-100.csv \
  -base-url http://127.0.0.1:8000 -ws-url ws://127.0.0.1:8000/ws \
  -out test/loadtest/reports/p2p-100u-rate1.json

# 3. Group run (creates one group containing all active users).
./bin/loadtest \
  -users 100 -chat-mode group -msg-rate 1 -duration 60s -cooldown 10s \
  -tokens-file /tmp/nonoka-tokens-100.csv \
  -out test/loadtest/reports/group-100u-rate1.json
```

## Multi-process group runs

A single process becomes CPU/connection bound before a large group saturates the server. Split the token pool into shards that all send into **one** group:

1. `-group-setup` creates a group from every user in `-tokens-file`, writes the topic to `-group-topic-out`, and exits without opening a WebSocket. Use a token file with exactly the intended `-users` pairs; the wrapper script trims a larger cached pool to a scenario-local file automatically.
2. Each shard runs with the full `-users` count plus `-shard-index i -shard-count N`. It selects tokens by original index (`poolIndex % N == i`), so scheduler phases interleave globally.
3. Every shard passes the same `-group-topic`; only the coordinator creates the group. `-chat-mode p2p` with `-shard-count > 1` is rejected.

The reproducible wrapper builds `bin/loadtest` if needed, sets up tokens once, creates the group, waits for Kafka lag 0 (when Kafka is discoverable), launches all shards concurrently, and prints a per-shard plus `jq` aggregate summary:

```bash
./scripts/loadtest-group.sh

# Shorter / smaller run:
USERS=100 RATE=1 DURATION=30s SHARDS=2 ./scripts/loadtest-group.sh

# Larger run with a hard lag gate:
USERS=1000 RATE=0.05 DURATION=60s SHARDS=4 REQUIRE_LAG_ZERO=1 \
  ./scripts/loadtest-group.sh
```

Environment overrides include `USERS`, `RATE`, `DURATION`, `SHARDS`, `OUT_DIR`, `BASE_URL`, `WS_URL`/`GATEWAYS`, `SHARD_CONCURRENCY` (concurrent connects per shard), `SKIP_SETUP`, `SMOOTH=0`, `GROUP_TOPIC`, and the Kafka lag-gate variables documented at the top of the script. The script never starts or stops containers.

Manual equivalent:

```bash
./bin/loadtest \
  -group-setup -tokens-file /tmp/nonoka-tokens-1000.csv \
  -group-topic-out /tmp/nonoka-group-topic.txt \
  -base-url http://127.0.0.1:18000

topic="$(cat /tmp/nonoka-group-topic.txt)"
for i in 0 1 2 3; do
  ./bin/loadtest \
    -chat-mode group -users 1000 -shard-index "$i" -shard-count 4 \
    -group-topic "$topic" -tokens-file /tmp/nonoka-tokens-1000.csv \
    -msg-rate 0.05 -duration 60s -warmup 5s -cooldown 10s \
    -base-url http://127.0.0.1:18000 -ws-url ws://127.0.0.1:18000/ws \
    -out "/tmp/group-shard-$i.json" &
done
wait
```

Run the shards concurrently, not one after another: each report covers only its own measured window and its own users.

`scripts/loadtest-group.sh` writes one JSON report per shard plus `aggregate.json`. The aggregate sums counters, computes latency means weighted by sample count, and reports p95/p99 as the **maximum shard p95/p99** (a conservative upper bound, not a merged percentile). Push counters are summed per-process and still only cover each process's own `client_msg_id`s.

`-tokens-out` also works on a normal run: after the registration/login phase the generated pairs are written before any WebSocket connects, so a failed connect does not lose the users. `-tokens-file` entries are copied to `-tokens-out` when both are set (useful for normalizing/trimming a pool).

Tokens are written atomically with mode `0600`. Blank lines and lines starting with `#` are ignored. Each run registers fresh usernames (timestamped), so `-setup-only` can be re-run at any time. **JWT TTL is 3600s in the demo/test configs** — regenerate the token file if it is older than an hour, otherwise connections fail auth.

## Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `-mode` | `raw` | `raw` or `sdk`. |
| `-chat-mode` | `p2p` | `p2p` (ring: user _i_ → user _i+1_) or `group` (one group with all active users). |
| `-base-url` | `http://127.0.0.1:8000` | HTTP API used for auth and group creation. |
| `-ws-url` | `ws://127.0.0.1:8000/ws` | Single WebSocket gateway. |
| `-gateways` | empty | Comma-separated gateway URLs, round-robined per user; overrides `-ws-url`. |
| `-users` | `100` | Total users in the run (across all shards when `-shard-count > 1`; must be ≥ 2 for a load run). |
| `-duration` | `30s` | Measured window. |
| `-msg-rate` | `1.0` | Messages/second/user. Gateway default per-connection limit is 10/s. |
| `-smooth` | `true` | Absolute-deadline scheduler with global phase and missed-tick skipping. `false` reproduces the legacy per-user ticker. |
| `-auto-ack` | `false` | Raw mode: send one `CMD_ACK_BATCH` per received `CMD_NOTIFY_BATCH`, matching Web/SDK auto-ack. Use it for receipt/delivery-status load tests. |
| `-msg-size` | `128` | Text payload bytes. |
| `-timeout` | `10s` | HTTP request and raw-mode WebSocket auth timeout. |
| `-warmup` | `2s` | Pre-measurement traffic; counters and latencies reset afterwards. |
| `-cooldown` | `0` | Keep clients connected after the measured window, then report how many ACK/push/receipt packets drained in. `0` disables the extra window (the fixed 5s drain still runs). |
| `-out` | empty | Write the JSON report here. |
| `-tokens-file` | empty | Read `userID,token` pairs and skip register/login. |
| `-tokens-out` | empty | Write generated (or loaded) `userID,token` pairs after setup. |
| `-setup-only` | `false` | Register/login users, write `-tokens-out`, exit without connecting. Requires `-tokens-out`. |
| `-setup-concurrency` | `5` | Concurrent register/login and connect requests during setup. |
| `-group-topic` | empty | Use an existing group topic instead of creating a group (required for multi-process group runs). |
| `-group-setup` | `false` | Create one group from every user in `-tokens-file`, write `-group-topic-out`, exit without WebSockets. |
| `-group-topic-out` | empty | Write the created (or shared) group topic to this file. |
| `-shard-index` | `0` | This process's shard (`0 … shard-count-1`). Selects tokens where original index `% shard-count == shard-index`. |
| `-shard-count` | `1` | Number of load-generator processes sharing the token pool and group topic. `> 1` is rejected for P2P. |
| `-reconnect-every` | `0` | SDK mode: interval between forced reconnect storms. |
| `-reconnect-users` | `1` | SDK mode: users reconnected per storm. |
| `-sdk-pipeline` | `false` | SDK mode: allow multiple in-flight sends per user. |
| `-sdk-inflight` | `0` | SDK mode: max in-flight sends/user (0 = auto from rate, capped at 16). |

## Scheduler: smooth (default) vs legacy burst

`-smooth=true` (default) schedules each user against absolute deadlines:

```text
phase_i = interval * originalTokenIndex_i / totalUsers
send at phase_i, phase_i + interval, phase_i + 2*interval, ...
```

This spreads first sends across one full interval instead of synchronizing every client on the same ticker boundary. Each shard keeps the original token index, so phases interleave across processes even when the local shard arrays are re-indexed. If a client falls behind by one interval or more, the missed ticks are skipped (`skipped_ticks` in the report) rather than sent in a catch-up burst.

`-smooth=false` uses one `time.Ticker` per user, exactly like the old harness: first send after a full interval, all clients phase-aligned, no skipping. Use it only for comparison. At long intervals (for example 1000 users at 0.05 msg/s = 20s interval), the old ticker could produce zero or one send per user in a short window, so those runs measured ticker alignment rather than sustained throughput. **Prior reports from that pattern (e.g. 1000 users @ 0.05 msg/s over 20s) are not valid group-throughput results; rerun them with smooth scheduling or `scripts/loadtest-group.sh`.**

`expected_sends`, `sent_deficit`, `skipped_ticks`, and `scheduler_lag_ms` in the JSON report make pacing health explicit. A small deficit is normal at window boundaries; a large deficit with high scheduler lag means the generator itself could not keep up.

## Clean-run procedure

Docker services are **not** started by the harness or the baseline script. Start the stack first and verify it is reachable:

```bash
make demo
docker compose -f docker-compose.yml ps
curl -sS -o /dev/null http://127.0.0.1:8000/metrics   # gateway is up
```

For each baseline (restart between configurations if you are comparing them):

1. **Restart msgworker** so per-process caches and in-flight batches are cleared:

   ```bash
   docker compose -f docker-compose.yml restart msgworker
   ```

2. **Wait until Kafka consumer lag is zero.** For the demo (Confluent image):

   ```bash
   docker compose -f docker-compose.yml exec kafka \
     kafka-consumer-groups --bootstrap-server localhost:9092 \
     --describe --group msgworker-group
   ```

   For the `docker-compose.test.yml` dependencies (Apache Kafka image):

   ```bash
   docker compose -f docker-compose.test.yml exec kafka-test \
     /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
     --describe --group msgworker-group
   ```

   Every partition must show `LAG 0`. Do not start a measured run while lag is rising. (A never-used cluster may report "group not found"; that is effectively zero — start a short warmup first if you want a definite reading.)

3. **Set up tokens once** (per user count) with `-setup-only` as shown above.

4. **Run the load test** with `-cooldown 10s` for 300+ users so late receipts and pushes are drained before the report. Compare runs only when the `Post-Cooldown Drain` deltas are small.

5. **Repeat the same configuration 3 times.** Each repetition: restart msgworker, confirm lag 0, let the cluster drain/cooldown, then run. Report the median (and spread) of the three runs, not a single sample.

For multi-process group runs, `scripts/loadtest-group.sh` performs the Kafka lag wait itself when a Kafka container is discoverable and supports `REQUIRE_LAG_ZERO=1` (fail instead of warning after `LAG_WAIT_TIMEOUT`). It does not restart msgworker or start containers; do that part explicitly.

For two gateways (for example `configs/loadtest/config.yaml`, ports 18000 / 18002):

```bash
./bin/loadtest -users 300 \
  -gateways ws://127.0.0.1:18000/ws,ws://127.0.0.1:18002/ws \
  -base-url http://127.0.0.1:18000 \
  -tokens-file /tmp/nonoka-tokens-300.csv
```

Scale demo (`make demo-scale`) exposes nginx on port 18000:

```bash
BASE_URL=http://127.0.0.1:18000 WS_URL=ws://127.0.0.1:18000/ws \
  ./scripts/loadtest-baseline.sh
```

## Auto-ACK load

Real Web and Go SDK clients auto-ACK every delivered message. Raw mode does not by default, so throughput runs without `-auto-ack` understate receipt-path cost. Use `-auto-ack` when measuring delivery receipts, Mongo delivery-status writes, or gateway receipt-worker saturation.

```bash
./bin/loadtest -mode raw -chat-mode group -users 100 -msg-rate 2 \
  -auto-ack -tokens-file /tmp/nonoka-tokens-100.csv
```

Group ACKs are coalesced by the gateway to one delivery receipt per `(topic, topic_seq)` and do not write a per-recipient `delivery_status` row. `nonoka_gateway_receipt_dropped_total` reports any receipt tasks dropped by the bounded worker pool.

## Reading the report

Counters are cumulative over the measured window (warmup excluded). When `-cooldown` is set, the main report uses counters read after the cooldown + fixed drain, and a final **Post-Cooldown Drain** section compares test-end and drained values.

| Metric | Produced by | Meaning / what to look for |
| --- | --- | --- |
| `users` / `active_users` | client | Active clients in **this process** after connect failures. `users` is the historical field name. |
| `total_users` / `assigned_users` | client | `total_users` is the logical run size (`-users`, across shards); `assigned_users` is how many tokens this shard selected before connect. |
| `shard_index` / `shard_count` / `smooth` | client | Which shard produced the report and whether the smooth scheduler was used. |
| `expected_sends` / `sent_deficit` / `sent_deficit_pct` / `skipped_ticks` | client scheduler | Expected ticks for this process's active users, how many sends are missing, and how many ticks were dropped while behind. |
| `scheduler_lag_ms` | client scheduler | Scheduled deadline → actual send latency. Rising max/mean means client-side scheduling pressure (GC, CPU, socket writes). |
| `total_sent` | client | Frames successfully written to the client's socket. Not proof the server accepted them. `total_sent / duration` is the effective send rate. |
| `total_acked` (ACK) | gateway `CMD_PUBLISH` / `SendMessageReply` | Gateway validated the publish and the Kafka produce returned. ACK ratio should approach 100%; a low ratio with `send_failures = 0` points at gateway errors, rate limiting, auth/topic denials, or client-side write/read saturation. |
| `total_pushed` (push) | msgworker → gateway `CMD_NOTIFY_BATCH` | Message was consumed from Kafka, persisted, and fanned out. Counted only for `client_msg_id`s originated by **this process** (warmup and unrelated traffic are excluded). This is **not** 1:1 with sends: P2P persists/sends to both participants, so both live participants receive a push (`~2× sent` in this ring), and group mode pushes to every member (`~sent × members`). A 100-user group at 1 msg/s therefore produces roughly `10k` pushes/s client-side. |
| `total_receipts` | msgworker → sender `CMD_SEND_RECEIPT` | The message was persisted and a receipt was sent back to the original sender. Receipts are batched (`receipt_batch_timeout`, default milliseconds), so one receipt per message but with extra queueing delay. After a proper drain, receipts should approach `total_sent` in both P2P and group mode. |
| `ack_latency_ms` | client | Send timestamp → ACK packet processed. Covers auth/topic checks and Kafka produce. |
| `push_latency_ms` | client | Send timestamp → receiver push processed. Covers Kafka consume, ID/seq allocation, MongoDB write, and gateway fan-out. |
| `receipt_latency_ms` | client | Send timestamp → sender receipt processed. Covers persistence plus receipt batching, so its tail is usually the largest. |
| `send_failures` | client | WebSocket write errors (broken/closed connection). |
| `connect_failures` / `auth_failures` | client | Failed WS connect/auth or failed register/login during setup. |
| `reconnects` | SDK mode | Automatic reconnect attempts scheduled after a disconnect plus completed forced reconnect storms. A server-side gateway kill should make this non-zero. |

Each process only counts pushes for `client_msg_id`s it originated (`push_counting_scope = originated_client_msg_ids`). With multiple shards, sum the shard reports for the client-side view, but **cross-check total push throughput with gateway `/metrics`**: a saturated client process under-counts pushes, and no single report can see another process's messages.

`Post-Cooldown Drain` deltas are late arrivals, not extra load:

- Large ACK delta → the measured window ended while ACKs were still queued; extend `-cooldown` or reduce rate/users for a cleaner comparison.
- Large receipt delta → msgworker was still working through its backlog (also check Kafka lag and restart msgworker).
- Large push delta in group mode is normal: fan-out is much larger than the send count.

Reference expectations:

- ACK ≈ sent, receipts ≈ sent after drain, no send/connect/auth failures.
- Pushes ≈ 2× sent for P2P (sender and receiver copies); pushes ≈ sent × group members for group mode.
- If the client process itself saturates at high fan-out (one process parsing ~10k+ pushes/s), client-side push/receipt counts under-report while server metrics (`/metrics` on the gateway, msgworker probe port 18001 inside the container) still show full processing. Lower users/rate or split clients before concluding the server regressed.

## Baseline matrix script

`scripts/loadtest-baseline.sh` builds `bin/loadtest`, prepares token pools, runs P2P 100/300/1000 users at 1 and 2 msg/s/user, then group 100 users at 1 msg/s/user, and writes one JSON report per case.

```bash
./scripts/loadtest-baseline.sh

# Subset / shorter run:
P2P_USERS="100 300" P2P_RATES=1 DURATION=30s COOLDOWN=10s \
  ./scripts/loadtest-baseline.sh

# Reuse tokens from a previous run (fails clearly if they are missing/expired):
SKIP_SETUP=1 ./scripts/loadtest-baseline.sh
```

Environment overrides: `BASE_URL`, `WS_URL`, `GATEWAYS`, `MODE`, `DURATION`, `WARMUP`, `COOLDOWN`, `MSG_SIZE`, `SETUP_CONCURRENCY`, `SKIP_SETUP`, `OUT_DIR`, `TOKENS_DIR`, `P2P_USERS`, `P2P_RATES`, `GROUP_USERS`, `GROUP_RATE`, `BIN`.

Defaults: reports go to `test/loadtest/reports/baseline-<timestamp>/`, tokens to `${TMPDIR:-/tmp}/nonoka-loadtest-tokens/` (outside the repo, mode 0600). The script checks `curl "$BASE_URL"` first and exits with a clear error if no gateway is reachable. Delete the token directory to force fresh users (needed after the 1h JWT TTL).

## Notes

- `-users` is the total run size; each shard activates `1/shard-count` of it. A load run requires at least 2 active users in the logical pool (P2P needs at least 2 active in the process; group shards may have fewer local users).
- `-setup-only` accepts 1+, `-group-setup` needs at least 2 users in the token file.
- Counters use per-client timestamp maps keyed by `client_msg_id`; high user/rate combinations increase client memory and CPU. This is a load generator, not a production client.
- The harness never starts Docker services, changes configs, or restarts msgworker; all of that is explicit in the procedure above. `scripts/loadtest-group.sh` only queries Docker to discover Kafka for the lag gate.
