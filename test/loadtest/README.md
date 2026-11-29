# Load test harness (`bin/loadtest`)

WebSocket load generator for Nonoka IM. It registers/logs in users over HTTP,
connects them to one or more gateways, sends messages in a ring at a fixed
per-user rate, and reports ACK / push / send-receipt counts and latencies.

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

When running the binaries directly (not via `make demo`), both the Gateway and
MsgWorker must use the same internal token; the Gateway fails closed otherwise:

```bash
export INTERNAL_PUSH_TOKEN=loadtest-internal
export AGENT_SECRET_KEY=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa   # >=32 bytes
export BOT_SECRET_KEY=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
export OPENFGA_API_URL=http://127.0.0.1:8081
export OPENFGA_API_TOKEN=nonoka-openfga-test-key
export OPENFGA_AUTO_BOOTSTRAP=true
```

Start `make test-deps-up`, create `im-messages` (or set
`KAFKA_ENSURE_TOPICS=true` on the msgworker), and start the Gateway before the
MsgWorker. The loadtest config already ignores Mongo replica-set discovery with
`directConnection=true`.

## Quick start (tokens separate from measurement)

bcrypt and login are CPU-heavy. Register once with `-setup-only`, then run the
load test with `-tokens-file` so setup work does not contend with the gateway /
msgworker during the measured window.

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

`-tokens-out` also works on a normal run: after the registration/login phase
the generated pairs are written before any WebSocket connects, so a failed
connect does not lose the users. `-tokens-file` entries are copied to
`-tokens-out` when both are set (useful for normalizing/trimming a pool).

Tokens are written atomically with mode `0600`. Blank lines and lines starting
with `#` are ignored. Each run registers fresh usernames (timestamped), so
`-setup-only` can be re-run at any time. **JWT TTL is 3600s in the demo/test
configs** — regenerate the token file if it is older than an hour, otherwise
connections fail auth.

## Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `-mode` | `raw` | `raw` or `sdk`. |
| `-chat-mode` | `p2p` | `p2p` (ring: user *i* → user *i+1*) or `group` (one group with all active users). |
| `-base-url` | `http://127.0.0.1:8000` | HTTP API used for auth and group creation. |
| `-ws-url` | `ws://127.0.0.1:8000/ws` | Single WebSocket gateway. |
| `-gateways` | empty | Comma-separated gateway URLs, round-robined per user; overrides `-ws-url`. |
| `-users` | `100` | Concurrent users (must be ≥ 2 for a load run). |
| `-duration` | `30s` | Measured window. |
| `-msg-rate` | `1.0` | Messages/second/user. Gateway default per-connection limit is 10/s. |
| `-msg-size` | `128` | Text payload bytes. |
| `-timeout` | `10s` | HTTP request and raw-mode WebSocket auth timeout. |
| `-warmup` | `2s` | Pre-measurement traffic; counters and latencies reset afterwards. |
| `-cooldown` | `0` | Keep clients connected after the measured window, then report how many ACK/push/receipt packets drained in. `0` disables the extra window (the fixed 5s drain still runs). |
| `-out` | empty | Write the JSON report here. |
| `-tokens-file` | empty | Read `userID,token` pairs and skip register/login. |
| `-tokens-out` | empty | Write generated (or loaded) `userID,token` pairs after setup. |
| `-setup-only` | `false` | Register/login users, write `-tokens-out`, exit without connecting. Requires `-tokens-out`. |
| `-setup-concurrency` | `5` | Concurrent register/login and connect requests during setup. |
| `-reconnect-every` | `0` | SDK mode: interval between forced reconnect storms. |
| `-reconnect-users` | `1` | SDK mode: users reconnected per storm. |
| `-sdk-pipeline` | `false` | SDK mode: allow multiple in-flight sends per user. |
| `-sdk-inflight` | `0` | SDK mode: max in-flight sends/user (0 = auto from rate, capped at 16). |

## Clean-run procedure

Docker services are **not** started by the harness or the baseline script.
Start the stack first and verify it is reachable:

```bash
make demo
docker compose -f docker-compose.yml ps
curl -sS -o /dev/null http://127.0.0.1:8000/metrics   # gateway is up
```

For each baseline (restart between configurations if you are comparing them):

1. **Restart msgworker** so per-process caches and in-flight batches are
   cleared:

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

   Every partition must show `LAG 0`. Do not start a measured run while lag is
   rising. (A never-used cluster may report "group not found"; that is
   effectively zero — start a short warmup first if you want a definite
   reading.)

3. **Set up tokens once** (per user count) with `-setup-only` as shown above.

4. **Run the load test** with `-cooldown 10s` for 300+ users so late receipts
   and pushes are drained before the report. Compare runs only when the
   `Post-Cooldown Drain` deltas are small.

5. Repeat: restart msgworker, confirm lag 0, run the next configuration.

For two gateways (for example `configs/loadtest/config.yaml`, ports 18000 /
18002):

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

## Reading the report

Counters are cumulative over the measured window (warmup excluded). When
`-cooldown` is set, the main report uses counters read after the cooldown +
fixed drain, and a final **Post-Cooldown Drain** section compares test-end and
drained values.

| Metric | Produced by | Meaning / what to look for |
| --- | --- | --- |
| `total_sent` | client | Frames successfully written to the client's socket. Not proof the server accepted them. `total_sent / duration` is the effective send rate. |
| `total_acked` (ACK) | gateway `CMD_PUBLISH` / `SendMessageReply` | Gateway validated the publish and the Kafka produce returned. ACK ratio should approach 100%; a low ratio with `send_failures = 0` points at gateway errors, rate limiting, auth/topic denials, or client-side write/read saturation. |
| `total_pushed` (push) | msgworker → gateway `CMD_NOTIFY` | Message was consumed from Kafka, persisted, and fanned out. Counted only for `client_msg_id`s sent during the measured window (warmup and unrelated traffic are excluded). This is **not** 1:1 with sends: P2P persists/sends to both participants, so both live participants receive a push (`~2× sent` in this ring), and group mode pushes to every member (`~sent × members`). A 100-user group at 1 msg/s therefore produces roughly `10k` pushes/s client-side. |
| `total_receipts` | msgworker → sender `CMD_SEND_RECEIPT` | The message was persisted and a receipt was sent back to the original sender. Receipts are batched (`receipt_batch_timeout`, default milliseconds), so one receipt per message but with extra queueing delay. After a proper drain, receipts should approach `total_sent` in both P2P and group mode. |
| `ack_latency_ms` | client | Send timestamp → ACK packet processed. Covers auth/topic checks and Kafka produce. |
| `push_latency_ms` | client | Send timestamp → receiver push processed. Covers Kafka consume, ID/seq allocation, MongoDB write, and gateway fan-out. |
| `receipt_latency_ms` | client | Send timestamp → sender receipt processed. Covers persistence plus receipt batching, so its tail is usually the largest. |
| `send_failures` | client | WebSocket write errors (broken/closed connection). |
| `connect_failures` / `auth_failures` | client | Failed WS connect/auth or failed register/login during setup. |
| `reconnects` | SDK mode | Forced reconnects completed. |

`Post-Cooldown Drain` deltas are late arrivals, not extra load:

- Large ACK delta → the measured window ended while ACKs were still queued;
  extend `-cooldown` or reduce rate/users for a cleaner comparison.
- Large receipt delta → msgworker was still working through its backlog (also
  check Kafka lag and restart msgworker).
- Large push delta in group mode is normal: fan-out is much larger than the
  send count.

Reference expectations:

- ACK ≈ sent, receipts ≈ sent after drain, no send/connect/auth failures.
- Pushes ≈ 2× sent for P2P (sender and receiver copies); pushes ≈ sent × group
  members for group mode.
- If the client process itself saturates at high fan-out (one process parsing
  ~10k+ pushes/s), client-side push/receipt counts under-report while server
  metrics (`/metrics` on the gateway, msgworker probe port 18001 inside the
  container) still show full processing. Lower users/rate or split clients
  before concluding the server regressed.

## Baseline matrix script

`scripts/loadtest-baseline.sh` builds `bin/loadtest`, prepares token pools,
runs P2P 100/300/1000 users at 1 and 2 msg/s/user, then group 100 users at
1 msg/s/user, and writes one JSON report per case.

```bash
./scripts/loadtest-baseline.sh

# Subset / shorter run:
P2P_USERS="100 300" P2P_RATES=1 DURATION=30s COOLDOWN=10s \
  ./scripts/loadtest-baseline.sh

# Reuse tokens from a previous run (fails clearly if they are missing/expired):
SKIP_SETUP=1 ./scripts/loadtest-baseline.sh
```

Environment overrides: `BASE_URL`, `WS_URL`, `GATEWAYS`, `MODE`, `DURATION`,
`WARMUP`, `COOLDOWN`, `MSG_SIZE`, `SETUP_CONCURRENCY`, `SKIP_SETUP`, `OUT_DIR`,
`TOKENS_DIR`, `P2P_USERS`, `P2P_RATES`, `GROUP_USERS`, `GROUP_RATE`, `BIN`.

Defaults: reports go to `test/loadtest/reports/baseline-<timestamp>/`, tokens
to `${TMPDIR:-/tmp}/nonoka-loadtest-tokens/` (outside the repo, mode 0600).
The script checks `curl "$BASE_URL"` first and
exits with a clear error if no gateway is reachable. Delete the token directory
to force fresh users (needed after the 1h JWT TTL).

## Notes

- `-users` must be at least 2 for a load run; `-setup-only` accepts 1+.
- Counters use per-client timestamp maps keyed by `client_msg_id`; high
  user/rate combinations increase client memory and CPU. This is a load
  generator, not a production client.
- The harness never starts Docker services, changes configs, or restarts
  msgworker; all of that is explicit in the procedure above.
