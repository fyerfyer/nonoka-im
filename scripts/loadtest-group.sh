#!/usr/bin/env bash
#
# loadtest-group.sh — reproducible multi-process group benchmark.
#
# Creates one group containing every user in the token pool, then runs
# SHARDS independent loadtest processes. Each shard connects its own slice of
# users (original token index % shard-count == shard-index) and sends into the
# same group topic, so the gateway/msgworker see one N-member group instead of
# N separate member groups.
#
# The script never starts or stops Docker services. It only uses docker to
# discover a running Kafka container for the consumer-lag gate.
#
# Environment:
#   USERS              total users / group members              (1000)
#   RATE               messages/second/user                     (0.05)
#   DURATION           measured window                          (60s)
#   WARMUP             pre-measurement window                   (5s)
#   COOLDOWN           post-test drain window                   (10s)
#   SHARDS             load-generator processes                 (4)
#   SHARD_CONCURRENCY  concurrent connects per shard            (8)
#   BASE_URL           HTTP API                                 (http://127.0.0.1:18000)
#   WS_URL             WebSocket gateway                        (ws://127.0.0.1:18000/ws)
#   GATEWAYS           comma-separated gateways; overrides WS_URL
#   OUT_DIR            reports, logs, tokens snapshot           (test/loadtest/reports/group-<ts>)
#   TOKENS_FILE        cached userID,token CSV                  (${TMPDIR:-/tmp}/nonoka-loadtest-group/tokens-$USERS.csv)
#   SETUP_CONCURRENCY  concurrent register/login during setup   (8)
#   SKIP_SETUP=1       reuse TOKENS_FILE; never register users
#   SMOOTH=0           compare against the legacy ticker scheduler
#   AUTO_ACK=1         send CMD_ACK for every notify (Web/SDK-like receipt load)
#   GROUP_TOPIC        reuse an existing group topic instead of running -group-setup
#   MSG_SIZE           payload bytes                            (128)
#   BIN                loadtest binary                          (<repo>/bin/loadtest)
#
# Kafka lag gate (before the measured run):
#   KAFKA_GROUP          consumer group                       (msgworker-group)
#   KAFKA_CONTAINER      Kafka container name                 (auto-discovered)
#   KAFKA_BOOTSTRAP      bootstrap inside the container       (auto: localhost:19092, :9092)
#   LAG_WAIT_TIMEOUT     seconds to wait for lag 0            (120)
#   LAG_POLL_INTERVAL    poll interval in seconds             (2)
#   REQUIRE_LAG_ZERO=1   fail instead of warning on timeout
#
# Aggregation uses jq:
#   - counters are summed across shards
#   - latency means are weighted by sample count
#   - p95/p99 are the maximum shard p95/p99 (a conservative upper bound)
#   - push counters only include client_msg_ids originated by each process;
#     cross-check gateway /metrics for total fan-out throughput.
#
# Examples:
#   ./scripts/loadtest-group.sh
#   USERS=100 RATE=1 DURATION=30s SHARDS=2 ./scripts/loadtest-group.sh
#   BASE_URL=http://127.0.0.1:18000 WS_URL=ws://127.0.0.1:18000/ws \
#     USERS=1000 RATE=0.05 DURATION=60s SHARDS=4 REQUIRE_LAG_ZERO=1 \
#     ./scripts/loadtest-group.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

BIN="${BIN:-$ROOT/bin/loadtest}"
BASE_URL="${BASE_URL:-http://127.0.0.1:18000}"
WS_URL="${WS_URL:-ws://127.0.0.1:18000/ws}"
GATEWAYS="${GATEWAYS:-}"
USERS="${USERS:-1000}"
RATE="${RATE:-0.05}"
DURATION="${DURATION:-60s}"
WARMUP="${WARMUP:-5s}"
COOLDOWN="${COOLDOWN:-10s}"
SHARDS="${SHARDS:-4}"
SHARD_CONCURRENCY="${SHARD_CONCURRENCY:-8}"
MSG_SIZE="${MSG_SIZE:-128}"
OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/group-$(date +%Y%m%d-%H%M%S)}"
TOKENS_FILE="${TOKENS_FILE:-${TMPDIR:-/tmp}/nonoka-loadtest-group/tokens-$USERS.csv}"
SETUP_CONCURRENCY="${SETUP_CONCURRENCY:-8}"
SKIP_SETUP="${SKIP_SETUP:-0}"
SMOOTH="${SMOOTH:-1}"
AUTO_ACK="${AUTO_ACK:-0}"
GROUP_TOPIC="${GROUP_TOPIC:-}"

KAFKA_GROUP="${KAFKA_GROUP:-msgworker-group}"
KAFKA_CONTAINER="${KAFKA_CONTAINER:-}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-}"
LAG_WAIT_TIMEOUT="${LAG_WAIT_TIMEOUT:-120}"
LAG_POLL_INTERVAL="${LAG_POLL_INTERVAL:-2}"
REQUIRE_LAG_ZERO="${REQUIRE_LAG_ZERO:-0}"

DOCKER_OK=0
KAFKA_CONTAINER_OK=""
KAFKA_BOOTSTRAP_OK=""
LAG_STATE="unknown"

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

warn() {
  echo "WARN: $*" >&2
}

info() {
  echo "==> $*"
}

with_timeout() {
  local seconds="$1"
  shift
  if command -v timeout >/dev/null 2>&1; then
    timeout "$seconds" "$@"
  else
    "$@"
  fi
}

# Go durations need a unit; accept bare integers as seconds.
normalize_duration() {
  local value="$1"
  if [[ "$value" =~ ^[0-9]+$ ]]; then
    echo "${value}s"
  else
    echo "$value"
  fi
}

validate_env() {
  [[ "$USERS" =~ ^[0-9]+$ ]] || fail "USERS must be a positive integer (got '$USERS')"
  (( USERS >= 2 )) || fail "USERS must be >= 2 for a group run"
  [[ "$SHARDS" =~ ^[0-9]+$ ]] || fail "SHARDS must be a positive integer (got '$SHARDS')"
  (( SHARDS >= 1 )) || fail "SHARDS must be >= 1"
  (( USERS >= SHARDS )) || fail "USERS ($USERS) must be >= SHARDS ($SHARDS)"
  [[ "$RATE" =~ ^[0-9]+([.][0-9]+)?$ ]] || fail "RATE must be a positive number (got '$RATE')"
  awk -v r="$RATE" 'BEGIN { exit !(r > 0) }' || fail "RATE must be > 0"
  [[ "$SHARD_CONCURRENCY" =~ ^[0-9]+$ ]] || fail "SHARD_CONCURRENCY must be a positive integer"
  (( SHARD_CONCURRENCY >= 1 )) || fail "SHARD_CONCURRENCY must be >= 1"
  [[ "$SETUP_CONCURRENCY" =~ ^[0-9]+$ ]] || fail "SETUP_CONCURRENCY must be a positive integer"
  (( SETUP_CONCURRENCY >= 1 )) || fail "SETUP_CONCURRENCY must be >= 1"
  [[ "$MSG_SIZE" =~ ^[0-9]+$ ]] || fail "MSG_SIZE must be an integer"
  (( MSG_SIZE >= 1 )) || fail "MSG_SIZE must be >= 1"
  [[ "$LAG_WAIT_TIMEOUT" =~ ^[0-9]+$ ]] || fail "LAG_WAIT_TIMEOUT must be an integer number of seconds"
  [[ "$LAG_POLL_INTERVAL" =~ ^[0-9]+$ ]] || fail "LAG_POLL_INTERVAL must be an integer number of seconds"
  (( LAG_POLL_INTERVAL >= 1 )) || fail "LAG_POLL_INTERVAL must be >= 1"
  case "$SKIP_SETUP" in 0|1) ;; *) fail "SKIP_SETUP must be 0 or 1" ;; esac
  case "$REQUIRE_LAG_ZERO" in 0|1) ;; *) fail "REQUIRE_LAG_ZERO must be 0 or 1" ;; esac
  case "$SMOOTH" in
    1|true) SMOOTH_FLAG=true ;;
    0|false) SMOOTH_FLAG=false ;;
    *) fail "SMOOTH must be 0/1 or true/false" ;;
  esac
  case "$AUTO_ACK" in
    1|true) AUTO_ACK_FLAG=true ;;
    0|false) AUTO_ACK_FLAG=false ;;
    *) fail "AUTO_ACK must be 0/1 or true/false" ;;
  esac
}

count_tokens() {
  local file="$1"
  awk -F',' '
    /^[[:space:]]*#/ { next }
    /^[[:space:]]*$/ { next }
    {
      uid = $1
      tok = $2
      gsub(/^[[:space:]\r]+|[[:space:]\r]+$/, "", uid)
      gsub(/^[[:space:]\r]+|[[:space:]\r]+$/, "", tok)
      if (uid ~ /^[0-9]+$/ && uid > 0 && tok != "") {
        n++
      }
    }
    END { print n + 0 }
  ' "$file" 2>/dev/null || echo 0
}

build_if_needed() {
  command -v go >/dev/null 2>&1 || fail "Go toolchain not found in PATH; cannot build $BIN"

  local stale=0
  if [[ ! -x "$BIN" ]]; then
    stale=1
    info "$BIN is missing; building it"
  else
    local newer dir
    for dir in "$ROOT/test/loadtest" "$ROOT/pkg/sdk" "$ROOT/api/im/v1"; do
      [[ -d "$dir" ]] || continue
      newer="$(find "$dir" -name '*.go' -newer "$BIN" -print -quit 2>/dev/null || true)"
      if [[ -n "$newer" ]]; then
        stale=1
        info "loadtest sources changed; rebuilding $BIN"
        break
      fi
    done
    if (( stale == 0 )) && { [[ "$ROOT/go.mod" -nt "$BIN" ]] || { [[ -f "$ROOT/go.sum" ]] && [[ "$ROOT/go.sum" -nt "$BIN" ]]; }; }; then
      stale=1
      info "go.mod/go.sum changed; rebuilding $BIN"
    fi
  fi

  if (( stale == 1 )); then
    mkdir -p "$(dirname -- "$BIN")"
    if ! (cd "$ROOT" && go build -o "$BIN" ./test/loadtest); then
      fail "failed to build ./test/loadtest into $BIN"
    fi
  fi
}

check_base_url() {
  command -v curl >/dev/null 2>&1 || fail "curl is required for the reachability check"
  if ! curl -sS --max-time 5 -o /dev/null "$BASE_URL"; then
    fail "cannot reach $BASE_URL. Start the stack first or set BASE_URL/WS_URL to a running gateway (this script never starts containers)."
  fi
}

# RUN_TOKENS is the exact-size token pool used by both group-setup and every
# shard. If TOKENS_FILE has extra cached users, trim a scenario-local copy so
# the group membership always matches -users.
prepare_token_pool() {
  local have
  have="$(count_tokens "$TOKENS_FILE" 2>/dev/null || echo 0)"

  if (( have < USERS )); then
    if [[ "$SKIP_SETUP" == "1" ]]; then
      fail "SKIP_SETUP=1 but $TOKENS_FILE has $have usable tokens (need $USERS)"
    fi
    info "Registering/logging in $USERS users (outside the measured window)"
    mkdir -p "$(dirname -- "$TOKENS_FILE")"
    if ! "$BIN" \
      -setup-only \
      -users "$USERS" \
      -setup-concurrency "$SETUP_CONCURRENCY" \
      -base-url "$BASE_URL" \
      -timeout 10s \
      -tokens-out "$TOKENS_FILE"; then
      fail "token setup failed for $USERS users; is the API at $BASE_URL reachable?"
    fi
    have="$(count_tokens "$TOKENS_FILE" 2>/dev/null || echo 0)"
    (( have >= USERS )) || fail "setup produced only $have usable tokens (need $USERS)"
  else
    info "Reusing $have cached tokens from $TOKENS_FILE (JWT TTL is typically 1h)"
  fi

  if (( have == USERS )); then
    RUN_TOKENS="$TOKENS_FILE"
    return 0
  fi

  RUN_TOKENS="$OUT_DIR/tokens-$USERS.csv"
  awk -F',' -v want="$USERS" '
    function trim(s) { gsub(/^[[:space:]\r]+|[[:space:]\r]+$/, "", s); return s }
    /^[[:space:]]*#/ { next }
    /^[[:space:]]*$/ { next }
    {
      uid = trim($1)
      tok = trim($2)
      if (uid ~ /^[0-9]+$/ && uid > 0 && tok != "" && n < want) {
        print uid "," tok
        n++
      }
    }
  ' "$TOKENS_FILE" > "$RUN_TOKENS"
  info "Token pool had $have usable pairs; using the first $USERS for this scenario: $RUN_TOKENS"
}

# ---------------------------------------------------------------------------
# Kafka consumer lag gate (same discovery approach as bench-cluster.sh)
# ---------------------------------------------------------------------------

discover_kafka_container() {
  if [[ -n "$KAFKA_CONTAINER" ]]; then
    printf '%s\n' "$KAFKA_CONTAINER"
    return 0
  fi
  local found
  found="$(with_timeout 5 docker ps --format '{{.Names}}\t{{.Image}}' 2>/dev/null | awk -F'\t' '
    tolower($1) ~ /kafka/ || tolower($2) ~ /kafka/ { print $1; exit }
  ' || true)"
  printf '%s\n' "$found"
}

kafka_bootstrap_candidates() {
  if [[ -n "$KAFKA_BOOTSTRAP" ]]; then
    printf '%s\n' "$KAFKA_BOOTSTRAP"
  else
    # 19092 is the in-container listener used by the demo/scale compose files;
    # 9092 is the Apache Kafka test dependency.
    printf '%s\n' 'localhost:19092' 'localhost:9092'
  fi
}

# Prints describe output on success, returns 2 when the group is missing, and
# 1 when the container/CLI/bootstrap cannot be queried.
kafka_describe() {
  local container="$1"
  local bootstrap="$2"
  local out rc cmd

  for cmd in kafka-consumer-groups kafka-consumer-groups.sh /opt/kafka/bin/kafka-consumer-groups.sh; do
    rc=0
    out="$(with_timeout 10 docker exec "$container" "$cmd" \
      --bootstrap-server "$bootstrap" \
      --describe \
      --group "$KAFKA_GROUP" 2>&1)" || rc=$?

    if (( rc == 0 )); then
      case "$out" in
        *"does not exist"*|*"Group not found"*|*"group not found"*)
          printf '%s\n' "$out"
          return 2
          ;;
      esac
      printf '%s\n' "$out"
      return 0
    fi
    case "$out" in
      *"does not exist"*|*"Group not found"*|*"group not found"*)
        printf '%s\n' "$out"
        return 2
        ;;
    esac
  done

  printf '%s\n' "$out"
  return 1
}

sum_kafka_lag() {
  awk '
    /^GROUP[[:space:]]/ {
      for (i = 1; i <= NF; i++) {
        if ($i == "LAG") {
          col = i
        }
      }
      next
    }
    col > 0 && $col ~ /^[0-9]+$/ {
      total += $col
    }
    END {
      if (col == 0) {
        print "unknown"
      } else {
        print total + 0
      }
    }
  '
}

init_docker() {
  if command -v docker >/dev/null 2>&1 && with_timeout 5 docker ps >/dev/null 2>&1; then
    DOCKER_OK=1
  fi
}

wait_for_kafka_lag() {
  if [[ "$LAG_STATE" == "unavailable" ]]; then
    return 0
  fi
  if (( DOCKER_OK == 0 )); then
    warn "docker is not available; skipping Kafka consumer-lag wait (set KAFKA_CONTAINER/KAFKA_BOOTSTRAP to enable it)"
    LAG_STATE="unavailable"
    return 0
  fi

  if [[ -z "$KAFKA_CONTAINER_OK" ]]; then
    KAFKA_CONTAINER_OK="$(discover_kafka_container)"
  fi
  if [[ -z "$KAFKA_CONTAINER_OK" ]]; then
    warn "no running Kafka container found; skipping Kafka consumer-lag wait (set KAFKA_CONTAINER)"
    LAG_STATE="unavailable"
    return 0
  fi

  local out rc lag last_lag deadline bootstrap
  last_lag=""
  deadline=$((SECONDS + LAG_WAIT_TIMEOUT))
  out=""

  while :; do
    if [[ -z "$KAFKA_BOOTSTRAP_OK" ]]; then
      rc=1
      for bootstrap in $(kafka_bootstrap_candidates); do
        rc=0
        out="$(kafka_describe "$KAFKA_CONTAINER_OK" "$bootstrap")" || rc=$?
        if (( rc == 0 )); then
          # Some Kafka CLI versions exit 0 even when every broker connection
          # failed, printing warnings instead of a group table. Require the
          # actual header before accepting this bootstrap.
          if printf '%s\n' "$out" | grep -q '^GROUP[[:space:]]'; then
            KAFKA_BOOTSTRAP_OK="$bootstrap"
            break
          fi
          continue
        fi
        if (( rc == 2 )); then
          warn "consumer group '$KAFKA_GROUP' was not found in $KAFKA_CONTAINER_OK; skipping Kafka lag wait"
          LAG_STATE="unavailable"
          return 0
        fi
      done
      if [[ -z "$KAFKA_BOOTSTRAP_OK" ]]; then
        warn "unable to query consumer group '$KAFKA_GROUP' in $KAFKA_CONTAINER_OK; skipping Kafka lag wait"
        LAG_STATE="unavailable"
        return 0
      fi
      info "Kafka lag gate: container=$KAFKA_CONTAINER_OK bootstrap=$KAFKA_BOOTSTRAP_OK group=$KAFKA_GROUP timeout=${LAG_WAIT_TIMEOUT}s"
    else
      rc=0
      out="$(kafka_describe "$KAFKA_CONTAINER_OK" "$KAFKA_BOOTSTRAP_OK")" || rc=$?
      if (( rc == 2 )); then
        warn "consumer group '$KAFKA_GROUP' disappeared; skipping Kafka lag wait"
        LAG_STATE="unavailable"
        return 0
      fi
      if (( rc != 0 )); then
        warn "failed to query Kafka consumer lag; skipping lag wait"
        LAG_STATE="unavailable"
        return 0
      fi
    fi

    lag="$(printf '%s\n' "$out" | sum_kafka_lag)"
    if [[ "$lag" == "unknown" ]]; then
      warn "could not parse LAG from kafka-consumer-groups output in $KAFKA_CONTAINER_OK; skipping Kafka lag wait"
      LAG_STATE="unavailable"
      return 0
    fi
    if [[ "$lag" != "$last_lag" ]]; then
      info "Kafka consumer lag for $KAFKA_GROUP: $lag"
      last_lag="$lag"
    fi
    if [[ "$lag" == "0" ]]; then
      return 0
    fi
    if (( SECONDS >= deadline )); then
      if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
        fail "Kafka consumer lag for $KAFKA_GROUP is $lag after ${LAG_WAIT_TIMEOUT}s; refusing to benchmark (REQUIRE_LAG_ZERO=1)"
      fi
      warn "Kafka consumer lag for $KAFKA_GROUP is still $lag after ${LAG_WAIT_TIMEOUT}s; continuing anyway"
      return 0
    fi
    sleep "$LAG_POLL_INTERVAL"
  done
}

# ---------------------------------------------------------------------------
# Run and aggregate
# ---------------------------------------------------------------------------

run_shards() {
  local topic="$1"
  local scenario="$2"
  local -a pids=()
  local i log json

  info "Launching $SHARDS shard(s): users=$USERS rate=$RATE/s/user duration=$DURATION smooth=$SMOOTH_FLAG auto_ack=$AUTO_ACK_FLAG"
  for (( i = 0; i < SHARDS; i++ )); do
    log="$OUT_DIR/shard-$i.log"
    json="$OUT_DIR/shard-$i.json"
    local -a args=(
      -mode raw
      -chat-mode group
      -users "$USERS"
      -shard-index "$i"
      -shard-count "$SHARDS"
      -group-topic "$topic"
      -tokens-file "$RUN_TOKENS"
      -base-url "$BASE_URL"
      -msg-rate "$RATE"
      -msg-size "$MSG_SIZE"
      -duration "$DURATION"
      -warmup "$WARMUP"
      -cooldown "$COOLDOWN"
      -setup-concurrency "$SHARD_CONCURRENCY"
      -smooth="$SMOOTH_FLAG"
      -auto-ack="$AUTO_ACK_FLAG"
      -out "$json"
    )
    if [[ -n "$GATEWAYS" ]]; then
      args+=(-gateways "$GATEWAYS")
    else
      args+=(-ws-url "$WS_URL")
    fi

    "$BIN" "${args[@]}" >"$log" 2>&1 &
    pids+=("$!")
    info "  shard $i -> pid ${pids[$i]}, log $log"
  done

  local failed=0 pid
  for pid in "${pids[@]}"; do
    if ! wait "$pid"; then
      failed=1
    fi
  done
  if (( failed != 0 )); then
    fail "one or more shards failed; inspect $OUT_DIR/shard-*.log"
  fi
  info "All shards finished"
  SCENARIO="$scenario"
}

aggregate_reports() {
  command -v jq >/dev/null 2>&1 || fail "jq is required for per-shard and aggregate summaries"

  local -a files=()
  local i
  for (( i = 0; i < SHARDS; i++ )); do
    [[ -f "$OUT_DIR/shard-$i.json" ]] || fail "missing report $OUT_DIR/shard-$i.json"
    files+=("$OUT_DIR/shard-$i.json")
  done

  info "Per-shard summary:"
  printf '%-10s %7s %9s %9s %9s %10s %10s %10s %10s\n' \
    "shard" "active" "sent" "acked" "receipts" "pushed" "expected" "deficit" "sched_max"
  local f
  for f in "${files[@]}"; do
    jq -r --arg name "$(basename "$f" .json)" '
      [$name, .active_users, .total_sent, .total_acked, .total_receipts,
       .total_pushed, .expected_sends, .sent_deficit, .scheduler_lag_ms.max_ms] | @tsv
    ' "$f" | awk -F'\t' '{
      printf "%-10s %7d %9d %9d %9d %10d %10d %10d %10.2f\n",
        $1, $2, $3, $4, $5, $6, $7, $8, $9
    }'
  done

  jq -s --arg scenario "$SCENARIO" '
    def sumfield($k): map(.[$k] // 0) | add;
    def agg_lat($k):
      [ .[] | select((.[$k].count // 0) > 0) ] as $xs
      | ($xs | map(.[$k].count) | add // 0) as $n
      | if $n == 0 then
          {count: 0, mean_ms: 0, max_ms: 0, p95_max_across_shards_ms: 0, p99_max_across_shards_ms: 0}
        else
          ($xs | map(.[$k].mean_ms * .[$k].count) | add) as $weighted
          | {
            count: $n,
            mean_ms: (($weighted / $n * 1000 | round) / 1000),
            max_ms: ($xs | map(.[$k].max_ms) | max),
            p95_max_across_shards_ms: ($xs | map(.[$k].p95_ms) | max),
            p99_max_across_shards_ms: ($xs | map(.[$k].p99_ms) | max)
          }
        end;

    (sumfield("expected_sends")) as $expected
    | (sumfield("total_sent")) as $sent
    | (sumfield("total_acked")) as $acked
    | (sumfield("total_receipts")) as $receipts
    | (sumfield("total_pushed")) as $pushed
    | (map(.duration_sec // 0) | max) as $duration
    | {
        scenario: $scenario,
        shards: length,
        total_users: (map(.total_users // 0) | max),
        assigned_users: sumfield("assigned_users"),
        active_users: sumfield("active_users"),
        duration_sec: $duration,
        msg_rate_per_user: (.[0].msg_rate_per_user // 0),
        smooth: (map(.smooth // false) | all),
        expected_sends: $expected,
        total_sent: $sent,
        total_acked: $acked,
        total_receipts: $receipts,
        total_pushed: $pushed,
        send_failures: sumfield("send_failures"),
        connect_failures: sumfield("connect_failures"),
        auth_failures: sumfield("auth_failures"),
        skipped_ticks: sumfield("skipped_ticks"),
        sent_deficit: ($expected - $sent),
        sent_deficit_pct: (if $expected > 0 then (((($expected - $sent) / $expected) * 100) * 1000 | round) / 1000 else 0 end),
        ack_ratio_pct: (if $sent > 0 then ((($acked / $sent) * 100) * 1000 | round) / 1000 else 0 end),
        receipt_ratio_pct: (if $sent > 0 then ((($receipts / $sent) * 100) * 1000 | round) / 1000 else 0 end),
        effective_send_rate: (if $duration > 0 then (($sent / $duration) * 1000 | round) / 1000 else 0 end),
        ack_latency_ms: agg_lat("ack_latency_ms"),
        push_latency_ms: agg_lat("push_latency_ms"),
        receipt_latency_ms: agg_lat("receipt_latency_ms"),
        scheduler_lag_ms: agg_lat("scheduler_lag_ms"),
        push_counting_scope: "originated_client_msg_ids",
        notes: [
          "Latency means are weighted by sample count across shards.",
          "p95/p99 are the maximum shard p95/p99 (conservative upper bounds).",
          "Push counters only cover each process own client_msg_ids; use gateway /metrics for total fan-out throughput."
        ]
      }
  ' "${files[@]}" > "$OUT_DIR/aggregate.json"

  info "Aggregate:"
  jq -r '
    "Scenario:            \(.scenario)",
    "Users:               \(.active_users) active / \(.assigned_users) assigned / \(.total_users) total",
    "Shards:              \(.shards) (smooth=\(.smooth))",
    "Duration:            \(.duration_sec)s at \(.msg_rate_per_user) msg/s/user",
    "Expected sends:      \(.expected_sends)",
    "Sent:                \(.total_sent) (deficit \(.sent_deficit), \(.sent_deficit_pct)%)",
    "ACKed:               \(.total_acked) (\(.ack_ratio_pct)%)",
    "Send receipts:       \(.total_receipts) (\(.receipt_ratio_pct)%)",
    "Pushed (own ids):    \(.total_pushed)",
    "Failures:            send=\(.send_failures) connect=\(.connect_failures) auth=\(.auth_failures)",
    "Skipped ticks:       \(.skipped_ticks)",
    "Effective send rate: \(.effective_send_rate) msg/s",
    "",
    "Latency (ms)                 count      mean       max   p95-max   p99-max",
    "  ACK                   \(.ack_latency_ms.count)\t\(.ack_latency_ms.mean_ms)\t\(.ack_latency_ms.max_ms)\t\(.ack_latency_ms.p95_max_across_shards_ms)\t\(.ack_latency_ms.p99_max_across_shards_ms)",
    "  Push                  \(.push_latency_ms.count)\t\(.push_latency_ms.mean_ms)\t\(.push_latency_ms.max_ms)\t\(.push_latency_ms.p95_max_across_shards_ms)\t\(.push_latency_ms.p99_max_across_shards_ms)",
    "  Receipt               \(.receipt_latency_ms.count)\t\(.receipt_latency_ms.mean_ms)\t\(.receipt_latency_ms.max_ms)\t\(.receipt_latency_ms.p95_max_across_shards_ms)\t\(.receipt_latency_ms.p99_max_across_shards_ms)",
    "  Scheduler lag         \(.scheduler_lag_ms.count)\t\(.scheduler_lag_ms.mean_ms)\t\(.scheduler_lag_ms.max_ms)\t\(.scheduler_lag_ms.p95_max_across_shards_ms)\t\(.scheduler_lag_ms.p99_max_across_shards_ms)",
    "",
    "Note: p95/p99 are max-across-shards (conservative). Push counters are per-process",
    "      for originated client_msg_ids; cross-check gateway /metrics for fan-out."
  ' "$OUT_DIR/aggregate.json"

  info "JSON reports:"
  printf '  %s\n' "$OUT_DIR"/shard-*.json "$OUT_DIR/aggregate.json"
}

main() {
  DURATION="$(normalize_duration "$DURATION")"
  WARMUP="$(normalize_duration "$WARMUP")"
  COOLDOWN="$(normalize_duration "$COOLDOWN")"

  validate_env
  build_if_needed
  check_base_url
  init_docker

  mkdir -p "$OUT_DIR"
  info "Reports: $OUT_DIR"
  info "This script never starts/stops containers; start the stack yourself."
  info "For a clean baseline: restart msgworker, wait for Kafka lag 0, cool down/drain, repeat 3x."

  prepare_token_pool

  local topic
  if [[ -n "$GROUP_TOPIC" ]]; then
    topic="$GROUP_TOPIC"
    info "Reusing existing GROUP_TOPIC: $topic"
  else
    local topic_file="$OUT_DIR/group-topic.txt"
    info "Creating one group from all $USERS users in $RUN_TOKENS"
    if ! "$BIN" \
      -group-setup \
      -tokens-file "$RUN_TOKENS" \
      -group-topic-out "$topic_file" \
      -base-url "$BASE_URL" \
      -timeout 10s; then
      fail "group setup failed; is the API at $BASE_URL reachable?"
    fi
    topic="$(tr -d '\r\n' < "$topic_file")"
    [[ -n "$topic" ]] || fail "group setup did not produce a topic in $topic_file"
  fi
  info "Group topic: $topic"

  wait_for_kafka_lag

  local scenario="group-${USERS}u-rate${RATE}-shards${SHARDS}-$(date +%H%M%S)"
  run_shards "$topic" "$scenario"
  aggregate_reports

  info "Group benchmark complete."
}

main "$@"
