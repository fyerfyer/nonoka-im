#!/usr/bin/env bash
#
# perf-gates.sh — run the reference group fan-out gates against a scale/cluster
# stack and fail on drops, consumer lag or missing throughput.
#
# Scenarios (1000-member group, 8 load-generator shards, one group topic):
#   push-100k   RATE=0.1  AUTO_ACK=0  -> 1000 msg/s * 1000 members = 100k push/s
#   ack-100k    RATE=0.1  AUTO_ACK=1  -> 100k notify ACKs/s expected
#   ack-50k     RATE=0.05 AUTO_ACK=1  -> 50k notify ACKs/s expected
#
# ACK note: Nonoka has no dedicated inbound-notify-ACK counter. The gate uses
# the scheduled group fan-out rate as the ACK ingress estimate (AUTO_ACK sends
# exactly one CMD_ACK per notify) and requires zero receipt/control drops. The
# loadtest client's publish-ACK ratio is checked separately.
#
# The script does NOT start or stop the stack. It builds bin/loadtest, creates
# tokens and one group outside the measured windows, then calls
# scripts/loadtest-group.sh once per selected scenario. Gateway and msgworker
# /metrics are captured before/after each run and summed across replicas.
#
# Environment:
#   BASE_URL             HTTP API (nginx)                  (http://127.0.0.1:18000)
#   WS_URL               WebSocket through nginx           (ws://127.0.0.1:18000/ws)
#   GATEWAYS             comma-separated direct gateways; overrides WS_URL
#   USERS                group members                     (1000)
#   SHARDS               load-generator processes          (8)
#   DURATION             measured window per scenario      (120s)
#   WARMUP / COOLDOWN    per-shard warmup / drain           (10s / 15s)
#   SHARD_CONCURRENCY    concurrent connects per shard     (8)
#   SCENARIOS            comma list of push-100k,ack-100k,ack-50k
#   TOKENS_FILE          cached userID,token CSV           (/tmp/nonoka-perf-gates/tokens-1000.csv)
#   TOKEN_MAX_AGE_SECONDS regenerate older tokens           (3300)
#   SKIP_SETUP=1         reuse TOKENS_FILE; never register users
#   GROUP_TOPIC          reuse an existing group topic
#   REUSE_GROUP=1        reuse OUT_DIR/group-topic.txt
#   OUT_DIR              reports (test/loadtest/reports/perf-gates-<ts>)
#   BIN                  loadtest binary                   (<repo>/bin/loadtest)
#
#   RATE_TOLERANCE       scheduled push-rate floor vs target (0.98)
#   PUSH_METRIC_RATIO    gateway push delta / expected pushes (0.98)
#   PUBLISH_METRIC_RATIO gateway publish/ACK delta / sent     (0.98)
#   PROCESSED_METRIC_RATIO msgworker processed / sent         (0.98)
#   CONNECT_RATIO        active users / USERS                 (0.99)
#   ACK_RATIO_MIN        client publish-ACK ratio percent     (99.0)
#   DEFICIT_PCT_MAX      scheduler send deficit percent       (1.0)
#   FAILURES_MAX         allowed send/connect/auth failures   (0)
#
#   KAFKA_GROUP          consumer group                    (msgworker-group)
#   KAFKA_CONTAINER      Kafka container name              (auto-discovered)
#   KAFKA_BOOTSTRAP      bootstrap inside the container    (auto: localhost:19092, :9093)
#   LAG_WAIT_TIMEOUT     seconds per lag-zero wait          (180)
#   LAG_POLL_INTERVAL    poll interval seconds              (2)
#   LAG_GATE=0           disable the lag gate
#   REQUIRE_LAG_ZERO=1   fail instead of warning on timeout (1)
#
#   METRICS_URLS         name=url[,name=url]; disables discovery
#   METRICS_DISCOVER=0   disable docker-based discovery
#   PROFILE=1            capture CPU profiles and cgroup cpu.stat per scenario
#   PROFILE_SECONDS      pprof CPU sample window in seconds         (30)
#   DRY_RUN=1            print the plan; no build/network/load commands
#
# PROFILE=1 needs Docker and gateway/msgworker pprof endpoints (the lean stack
# leaves OBSERVABILITY_PPROF_DISABLED unset). Profiling is best-effort: a failed
# capture is reported but does not fail a scenario gate.
#
# Usage:
#   ./scripts/perf-gates.sh
#   SCENARIOS=push-100k SKIP_SETUP=1 ./scripts/perf-gates.sh
#   GATEWAYS='ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws' \
#     METRICS_URLS='gw1=http://127.0.0.1:8001/metrics,gw2=http://127.0.0.1:8002/metrics' \
#     ./scripts/perf-gates.sh
#   PROFILE=1 SCENARIOS=ack-50k ./scripts/perf-gates.sh
#   DRY_RUN=1 ./scripts/perf-gates.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=lib/benchlib.sh
source "$ROOT/scripts/lib/benchlib.sh"

BIN="${BIN:-$ROOT/bin/loadtest}"
LOADTEST_SCRIPT="${LOADTEST_SCRIPT:-$ROOT/scripts/loadtest-group.sh}"
BASE_URL="${BASE_URL:-http://127.0.0.1:18000}"
WS_URL="${WS_URL:-ws://127.0.0.1:18000/ws}"
GATEWAYS="${GATEWAYS:-}"

USERS="${USERS:-1000}"
SHARDS="${SHARDS:-8}"
DURATION="${DURATION:-120s}"
WARMUP="${WARMUP:-10s}"
COOLDOWN="${COOLDOWN:-15s}"
SHARD_CONCURRENCY="${SHARD_CONCURRENCY:-8}"
MSG_SIZE="${MSG_SIZE:-128}"
SETUP_CONCURRENCY="${SETUP_CONCURRENCY:-8}"
SCENARIOS="${SCENARIOS:-}"

TOKENS_FILE="${TOKENS_FILE:-/tmp/nonoka-perf-gates/tokens-$USERS.csv}"
TOKEN_MAX_AGE_SECONDS="${TOKEN_MAX_AGE_SECONDS:-3300}"
SKIP_SETUP="${SKIP_SETUP:-0}"
GROUP_TOPIC="${GROUP_TOPIC:-}"
REUSE_GROUP="${REUSE_GROUP:-0}"
OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/perf-gates-$(date +%Y%m%d-%H%M%S)}"

RATE_TOLERANCE="${RATE_TOLERANCE:-0.98}"
PUSH_METRIC_RATIO="${PUSH_METRIC_RATIO:-0.98}"
PUBLISH_METRIC_RATIO="${PUBLISH_METRIC_RATIO:-0.98}"
PROCESSED_METRIC_RATIO="${PROCESSED_METRIC_RATIO:-0.98}"
CONNECT_RATIO="${CONNECT_RATIO:-0.99}"
ACK_RATIO_MIN="${ACK_RATIO_MIN:-99.0}"
DEFICIT_PCT_MAX="${DEFICIT_PCT_MAX:-1.0}"
FAILURES_MAX="${FAILURES_MAX:-0}"

KAFKA_GROUP="${KAFKA_GROUP:-msgworker-group}"
KAFKA_CONTAINER="${KAFKA_CONTAINER:-}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-}"
LAG_WAIT_TIMEOUT="${LAG_WAIT_TIMEOUT:-180}"
LAG_POLL_INTERVAL="${LAG_POLL_INTERVAL:-2}"
LAG_GATE="${LAG_GATE:-1}"
REQUIRE_LAG_ZERO="${REQUIRE_LAG_ZERO:-1}"

METRICS_URLS="${METRICS_URLS:-}"
METRICS_DISCOVER="${METRICS_DISCOVER:-1}"
BENCH_METRICS_URLS="$METRICS_URLS"
BENCH_METRICS_DISCOVER="$METRICS_DISCOVER"

PROFILE="${PROFILE:-0}"
PROFILE_SECONDS="${PROFILE_SECONDS:-30}"
PROFILE_PIDS=()

DRY_RUN="${DRY_RUN:-0}"
FAILED=0
RUN_TOKENS=""
GROUP_TOPIC_FILE="$OUT_DIR/group-topic.txt"
LAST_LAG=0
DOCKER_OK=0
KAFKA_CONTAINER_OK=""
KAFKA_BOOTSTRAP_OK=""

info() { echo "==> $*" >&2; }
warn() { echo "WARN: $*" >&2; }
fail() { echo "ERROR: $*" >&2; exit 1; }

json_bool() {
  if [[ "$1" == "1" ]]; then
    echo true
  else
    echo false
  fi
}

usage() {
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'
}

parse_args() {
  while (( $# > 0 )); do
    case "$1" in
      --dry-run)
        DRY_RUN=1
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        fail "unknown argument '$1'; configuration is via environment variables (use --help)"
        ;;
    esac
    shift
  done
}

normalize_duration() {
  local value="$1"
  if [[ "$value" =~ ^[0-9]+$ ]]; then
    echo "${value}s"
  else
    echo "$value"
  fi
}

scenario_rate() {
  case "$1" in
    push-100k) echo "0.1 0 100000" ;;
    ack-100k) echo "0.1 1 100000" ;;
    ack-50k) echo "0.05 1 50000" ;;
    *) return 1 ;;
  esac
}

scenario_selected() {
  local name="$1"
  [[ -z "$SCENARIOS" ]] && return 0
  [[ ",${SCENARIOS//[[:space:]]/}," == *",$name,"* ]]
}

validate_env() {
  local item scenario
  for item in SKIP_SETUP REUSE_GROUP DRY_RUN LAG_GATE REQUIRE_LAG_ZERO METRICS_DISCOVER PROFILE; do
    case "${!item}" in 0|1) ;; *) fail "$item must be 0 or 1 (got '${!item}')" ;; esac
  done
  [[ "$USERS" =~ ^[0-9]+$ ]] || fail "USERS must be a positive integer"
  (( USERS >= 2 )) || fail "USERS must be >= 2"
  [[ "$SHARDS" =~ ^[0-9]+$ ]] || fail "SHARDS must be a positive integer"
  (( SHARDS >= 1 )) || fail "SHARDS must be >= 1"
  (( USERS >= SHARDS )) || fail "USERS ($USERS) must be >= SHARDS ($SHARDS)"
  [[ "$SHARD_CONCURRENCY" =~ ^[0-9]+$ ]] || fail "SHARD_CONCURRENCY must be a positive integer"
  [[ "$LAG_WAIT_TIMEOUT" =~ ^[0-9]+$ ]] || fail "LAG_WAIT_TIMEOUT must be an integer"
  [[ "$LAG_POLL_INTERVAL" =~ ^[0-9]+$ ]] || fail "LAG_POLL_INTERVAL must be an integer"
  [[ "$TOKEN_MAX_AGE_SECONDS" =~ ^[0-9]+$ ]] || fail "TOKEN_MAX_AGE_SECONDS must be an integer"
  [[ "$FAILURES_MAX" =~ ^[0-9]+$ ]] || fail "FAILURES_MAX must be an integer"
  [[ "$PROFILE_SECONDS" =~ ^[0-9]+$ ]] || fail "PROFILE_SECONDS must be an integer"
  (( LAG_POLL_INTERVAL >= 1 )) || fail "LAG_POLL_INTERVAL must be >= 1"
  (( PROFILE_SECONDS >= 1 )) || fail "PROFILE_SECONDS must be >= 1"
  if [[ -n "$SCENARIOS" ]]; then
    local -a items=()
    IFS=',' read -r -a items <<< "$SCENARIOS"
    for scenario in "${items[@]}"; do
      scenario="${scenario//[[:space:]]/}"
      [[ -n "$scenario" ]] || fail "SCENARIOS contains an empty entry"
      scenario_rate "$scenario" >/dev/null || fail "unknown scenario '$scenario' (want push-100k, ack-100k, ack-50k)"
    done
  fi
}

build_loadtest() {
  command -v go >/dev/null 2>&1 || fail "Go toolchain not found; cannot build $BIN"
  local stale=0 newer dir
  if [[ ! -x "$BIN" ]]; then
    stale=1
  else
    for dir in "$ROOT/test/loadtest" "$ROOT/pkg/sdk" "$ROOT/api/im/v1"; do
      [[ -d "$dir" ]] || continue
      newer="$(find "$dir" -name '*.go' -newer "$BIN" -print -quit 2>/dev/null || true)"
      if [[ -n "$newer" ]]; then
        stale=1
        break
      fi
    done
    if (( stale == 0 )); then
      if [[ "$ROOT/go.mod" -nt "$BIN" ]] || { [[ -f "$ROOT/go.sum" ]] && [[ "$ROOT/go.sum" -nt "$BIN" ]]; }; then
        stale=1
      fi
    fi
  fi
  if (( stale == 1 )); then
    info "Building $BIN"
    mkdir -p "$(dirname -- "$BIN")"
    (cd "$ROOT" && go build -o "$BIN" ./test/loadtest)
  fi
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
      if (uid ~ /^[0-9]+$/ && uid > 0 && tok != "") n++
    }
    END { print n + 0 }
  ' "$file" 2>/dev/null || echo 0
}

trim_tokens() {
  local src="$1" dst="$2" want="$3"
  awk -F',' -v want="$want" '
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
  ' "$src" > "$dst"
}

check_base_url() {
  command -v curl >/dev/null 2>&1 || fail "curl is required"
  if ! curl -sS --max-time 5 -o /dev/null "$BASE_URL"; then
    fail "cannot reach $BASE_URL; start the scale/cluster stack first"
  fi
}

prepare_run_tokens() {
  local have mtime now age
  if [[ "$SKIP_SETUP" == "1" ]]; then
    [[ -f "$TOKENS_FILE" ]] || fail "SKIP_SETUP=1 but $TOKENS_FILE does not exist"
    have="$(count_tokens "$TOKENS_FILE")"
    (( have >= USERS )) || fail "SKIP_SETUP=1 but $TOKENS_FILE has $have usable tokens (need $USERS)"
  else
    if [[ -f "$TOKENS_FILE" ]]; then
      have="$(count_tokens "$TOKENS_FILE")"
      mtime="$(stat -c %Y "$TOKENS_FILE" 2>/dev/null || stat -f %m "$TOKENS_FILE" 2>/dev/null || echo 0)"
      now="$(date +%s)"
      age=$((now - mtime))
      if (( have >= USERS && mtime > 0 && age <= TOKEN_MAX_AGE_SECONDS )); then
        info "Reusing $have cached tokens from $TOKENS_FILE (age ${age}s)"
      else
        have=0
      fi
    else
      have=0
    fi
    if (( have < USERS )); then
      info "Registering/logging in $USERS users outside the measured window"
      mkdir -p "$(dirname -- "$TOKENS_FILE")"
      check_base_url
      "$BIN" \
        -setup-only \
        -users "$USERS" \
        -setup-concurrency "$SETUP_CONCURRENCY" \
        -base-url "$BASE_URL" \
        -timeout 10s \
        -tokens-out "$TOKENS_FILE" ||
        fail "token setup failed; is $BASE_URL reachable?"
      have="$(count_tokens "$TOKENS_FILE")"
      (( have >= USERS )) || fail "setup produced only $have usable tokens (need $USERS)"
    fi
  fi

  mkdir -p "$OUT_DIR"
  if (( have == USERS )); then
    RUN_TOKENS="$TOKENS_FILE"
  else
    RUN_TOKENS="$OUT_DIR/tokens-$USERS.csv"
    trim_tokens "$TOKENS_FILE" "$RUN_TOKENS" "$USERS"
    info "Using the first $USERS of $have cached tokens: $RUN_TOKENS"
  fi
}

ensure_group() {
  local topic=""
  if [[ -n "$GROUP_TOPIC" ]]; then
    info "Reusing group topic from GROUP_TOPIC: $GROUP_TOPIC"
    return 0
  fi
  if [[ "$REUSE_GROUP" == "1" && -s "$GROUP_TOPIC_FILE" ]]; then
    GROUP_TOPIC="$(tr -d '[:space:]' < "$GROUP_TOPIC_FILE")"
    info "Reusing group topic from $GROUP_TOPIC_FILE: $GROUP_TOPIC"
    return 0
  fi
  mkdir -p "$OUT_DIR"
  info "Creating one group with $USERS users (outside the measured windows)"
  "$BIN" \
    -group-setup \
    -tokens-file "$RUN_TOKENS" \
    -group-topic-out "$GROUP_TOPIC_FILE" \
    -base-url "$BASE_URL" ||
    fail "group setup failed"
  GROUP_TOPIC="$(tr -d '[:space:]' < "$GROUP_TOPIC_FILE")"
  [[ -n "$GROUP_TOPIC" ]] || fail "group setup produced an empty topic"
  info "Group topic: $GROUP_TOPIC"
}

# ---------------------------------------------------------------------------
# Kafka consumer-lag gate (same CLI discovery as loadtest-group.sh)
# ---------------------------------------------------------------------------

discover_kafka_container() {
  if [[ -n "$KAFKA_CONTAINER" ]]; then
    printf '%s\n' "$KAFKA_CONTAINER"
    return 0
  fi
  bench_with_timeout 5 docker ps --format '{{.Names}}\t{{.Image}}' 2>/dev/null | awk -F'\t' '
    tolower($1) ~ /kafka/ || tolower($2) ~ /kafka/ { print $1; exit }
  ' || true
}

kafka_bootstrap_candidates() {
  if [[ -n "$KAFKA_BOOTSTRAP" ]]; then
    printf '%s\n' "$KAFKA_BOOTSTRAP"
  else
    printf '%s\n' 'localhost:19092' 'localhost:9093'
  fi
}

kafka_describe() {
  local container="$1" bootstrap="$2" out rc cmd
  for cmd in kafka-consumer-groups kafka-consumer-groups.sh /opt/kafka/bin/kafka-consumer-groups.sh; do
    rc=0
    out="$(bench_with_timeout 10 docker exec "$container" "$cmd" \
      --bootstrap-server "$bootstrap" --describe --group "$KAFKA_GROUP" 2>&1)" || rc=$?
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
      for (i = 1; i <= NF; i++) if ($i == "LAG") col = i
      next
    }
    col > 0 && $col ~ /^[0-9]+$/ { total += $col }
    END { if (col == 0) print "unknown"; else print total + 0 }
  '
}

wait_for_lag_zero() {
  local phase="$1"
  if [[ "$LAG_GATE" == "0" ]]; then
    LAST_LAG=0
    return 0
  fi
  if (( DOCKER_OK == 0 )); then
    if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
      warn "docker is unavailable; cannot verify Kafka lag (set LAG_GATE=0 to opt out)"
      LAST_LAG="unknown"
      return 1
    fi
    warn "docker unavailable; skipping Kafka lag gate"
    LAST_LAG=0
    return 0
  fi
  if [[ -z "$KAFKA_CONTAINER_OK" ]]; then
    KAFKA_CONTAINER_OK="$(discover_kafka_container)"
  fi
  if [[ -z "$KAFKA_CONTAINER_OK" ]]; then
    if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
      warn "no Kafka container found; set KAFKA_CONTAINER or LAG_GATE=0"
      LAST_LAG="unknown"
      return 1
    fi
    warn "no Kafka container found; skipping lag gate"
    LAST_LAG=0
    return 0
  fi

  local out rc lag last="" deadline bootstrap
  deadline=$((SECONDS + LAG_WAIT_TIMEOUT))
  while :; do
    if [[ -z "$KAFKA_BOOTSTRAP_OK" ]]; then
      for bootstrap in $(kafka_bootstrap_candidates); do
        rc=0
        out="$(kafka_describe "$KAFKA_CONTAINER_OK" "$bootstrap")" || rc=$?
        if (( rc == 0 )) && printf '%s\n' "$out" | grep -q '^GROUP[[:space:]]'; then
          KAFKA_BOOTSTRAP_OK="$bootstrap"
          break
        fi
        if (( rc == 2 )); then
          if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
            warn "consumer group '$KAFKA_GROUP' not found while waiting for lag 0"
            LAST_LAG="unknown"
            return 1
          fi
          warn "consumer group '$KAFKA_GROUP' not found; skipping lag gate"
          LAST_LAG=0
          return 0
        fi
      done
      if [[ -z "$KAFKA_BOOTSTRAP_OK" ]]; then
        if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
          warn "cannot query consumer group '$KAFKA_GROUP' in $KAFKA_CONTAINER_OK"
          LAST_LAG="unknown"
          return 1
        fi
        warn "cannot query Kafka lag; skipping lag gate"
        LAST_LAG=0
        return 0
      fi
    else
      rc=0
      out="$(kafka_describe "$KAFKA_CONTAINER_OK" "$KAFKA_BOOTSTRAP_OK")" || rc=$?
      if (( rc == 2 )); then
        if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
          warn "consumer group '$KAFKA_GROUP' disappeared after $phase"
          LAST_LAG="unknown"
          return 1
        fi
        warn "consumer group disappeared; skipping lag gate"
        LAST_LAG=0
        return 0
      fi
      if (( rc != 0 )); then
        if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
          warn "failed to query Kafka lag after $phase"
          LAST_LAG="unknown"
          return 1
        fi
        warn "failed to query Kafka lag after $phase"
        LAST_LAG=0
        return 0
      fi
    fi

    lag="$(printf '%s\n' "$out" | sum_kafka_lag)"
    if [[ "$lag" == "unknown" ]]; then
      if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
        warn "could not parse Kafka lag after $phase"
        LAST_LAG="unknown"
        return 1
      fi
      warn "could not parse Kafka lag after $phase"
      LAST_LAG=0
      return 0
    fi
    if [[ "$lag" != "$last" ]]; then
      info "Kafka lag ($phase) for $KAFKA_GROUP: $lag"
      last="$lag"
    fi
    if [[ "$lag" == "0" ]]; then
      LAST_LAG=0
      return 0
    fi
    if (( SECONDS >= deadline )); then
      LAST_LAG="$lag"
      if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
        warn "Kafka lag for $KAFKA_GROUP is $lag after ${LAG_WAIT_TIMEOUT}s ($phase)"
        return 1
      fi
      warn "Kafka lag is still $lag after ${LAG_WAIT_TIMEOUT}s ($phase)"
      return 0
    fi
    sleep "$LAG_POLL_INTERVAL"
  done
}

# ---------------------------------------------------------------------------
# Optional CPU profiling (PROFILE=1)
# ---------------------------------------------------------------------------

# Starts one background CPU profile per gateway/msgworker container and takes
# the pre-run cgroup cpu.stat snapshot. Profiles run concurrently with the load
# generator; finish_profile_capture waits for them after the measured run.
start_profile_capture() {
  local scenario_dir="$1"
  PROFILE_PIDS=()
  [[ "$PROFILE" == "1" ]] || return 0
  if (( DOCKER_OK == 0 )); then
    warn "PROFILE=1 needs Docker; skipping CPU profiles and cgroup snapshots"
    return 0
  fi
  local profile_dir="$scenario_dir/metrics/profiles"
  local cgroup_dir="$scenario_dir/metrics/cgroup/before"
  mkdir -p "$profile_dir"
  if ! bench_capture_cgroup_cpu "$cgroup_dir"; then
    warn "no gateway/msgworker cgroup cpu.stat captured before $(basename "$scenario_dir")"
  fi
  local name container port safe
  while IFS='|' read -r name container port; do
    [[ -z "$container" ]] && continue
    safe="$(printf '%s' "$name" | tr -c 'A-Za-z0-9._-' '_')"
    info "Capturing ${PROFILE_SECONDS}s CPU profile from $name"
    (
      if ! bench_capture_cpu_profile "$profile_dir/$safe.pprof" "$container" "$port" "$PROFILE_SECONDS"; then
        echo "profile capture failed for $name ($container:$port)" > "$profile_dir/$safe.failed"
      fi
    ) &
    PROFILE_PIDS+=("$!")
  done < <(bench_profile_targets)
  if (( ${#PROFILE_PIDS[@]} == 0 )); then
    warn "no gateway/msgworker containers found; skipping CPU profiles"
  fi
}

# Takes the post-run cgroup snapshot immediately, then waits for the background
# profile captures so all artifacts are on disk before the scenario report.
finish_profile_capture() {
  local scenario_dir="$1"
  [[ "$PROFILE" == "1" ]] || return 0
  if (( DOCKER_OK == 0 )); then
    return 0
  fi
  if ! bench_capture_cgroup_cpu "$scenario_dir/metrics/cgroup/after"; then
    warn "no gateway/msgworker cgroup cpu.stat captured after $(basename "$scenario_dir")"
  fi
  local pid
  for pid in "${PROFILE_PIDS[@]:-}"; do
    [[ -n "$pid" ]] || continue
    wait "$pid" 2>/dev/null || true
  done
  PROFILE_PIDS=()
}

# ---------------------------------------------------------------------------
# Scenario execution and gates
# ---------------------------------------------------------------------------

run_scenario() {
  local name="$1" rate="$2" auto_ack="$3" target_rate="$4"
  local scenario_dir="$OUT_DIR/$name"
  local load_dir="$scenario_dir/loadtest"
  local aggregate="$load_dir/aggregate.json"
  local before_dir="$scenario_dir/metrics/before"
  local after_dir="$scenario_dir/metrics/after"
  local status="pass"
  local -a scenario_failures=()

  add_failure() {
    scenario_failures+=("$1")
    warn "[$name] gate failed: $1"
  }

  mkdir -p "$scenario_dir"
  info "Scenario $name: USERS=$USERS RATE=$rate AUTO_ACK=$auto_ack SHARDS=$SHARDS DURATION=$DURATION target=${target_rate} push/s"
  if ! bench_capture_metrics "$before_dir"; then
    add_failure "no /metrics endpoint captured before the run"
  fi
  start_profile_capture "$scenario_dir"

  local load_ok=1
  if ! (
    export USERS RATE="$rate" DURATION WARMUP COOLDOWN SHARDS SHARD_CONCURRENCY MSG_SIZE
    export BASE_URL WS_URL GATEWAYS TOKENS_FILE="$RUN_TOKENS" GROUP_TOPIC
    export OUT_DIR="$load_dir" AUTO_ACK="$auto_ack" SKIP_SETUP=1
    export KAFKA_GROUP KAFKA_CONTAINER KAFKA_BOOTSTRAP LAG_WAIT_TIMEOUT LAG_POLL_INTERVAL
    export REQUIRE_LAG_ZERO=1
    "$LOADTEST_SCRIPT"
  ) >"$scenario_dir/loadtest.log" 2>&1; then
    load_ok=0
    add_failure "loadtest-group.sh failed; see $scenario_dir/loadtest.log"
  fi

  finish_profile_capture "$scenario_dir"
  if ! bench_capture_metrics "$after_dir"; then
    add_failure "no /metrics endpoint captured after the run"
  fi
  if ! wait_for_lag_zero "$name"; then
    add_failure "Kafka lag did not reach 0 after $name"
  fi

  local total_sent=0 total_acked=0 active_users=0 duration_sec=0 expected_sends=0
  local sent_deficit=0 sent_deficit_pct=0 ack_ratio_pct=0
  local send_failures=0 connect_failures=0 auth_failures=0
  if [[ -f "$aggregate" ]]; then
    total_sent="$(jq -r '.total_sent // 0' "$aggregate")"
    total_acked="$(jq -r '.total_acked // 0' "$aggregate")"
    active_users="$(jq -r '.active_users // 0' "$aggregate")"
    duration_sec="$(jq -r '.duration_sec // 0' "$aggregate")"
    expected_sends="$(jq -r '.expected_sends // 0' "$aggregate")"
    sent_deficit="$(jq -r '.sent_deficit // 0' "$aggregate")"
    sent_deficit_pct="$(jq -r '.sent_deficit_pct // 0' "$aggregate")"
    ack_ratio_pct="$(jq -r '.ack_ratio_pct // 0' "$aggregate")"
    send_failures="$(jq -r '.send_failures // 0' "$aggregate")"
    connect_failures="$(jq -r '.connect_failures // 0' "$aggregate")"
    auth_failures="$(jq -r '.auth_failures // 0' "$aggregate")"
  else
    add_failure "aggregate report missing: $aggregate"
  fi
  if (( load_ok == 0 )); then
    add_failure "load generator returned non-zero"
  fi

  local expected_pushes expected_push_rate gateway_push_rate connect_ratio
  expected_pushes="$(awk -v s="$total_sent" -v u="$active_users" 'BEGIN { printf "%.0f", s * u }')"
  expected_push_rate="$(awk -v p="$expected_pushes" -v d="$duration_sec" 'BEGIN { if (d > 0) printf "%.3f", p / d; else print 0 }')"
  connect_ratio="$(awk -v a="$active_users" -v u="$USERS" 'BEGIN { if (u > 0) printf "%.4f", a / u; else print 0 }')"

  local -A mb=() ma=() md=() mf=()
  metric_load() {
    local family="$1" b a
    if b="$(bench_sum_family_dir "$before_dir" "$family")"; then
      mf["$family"]=1
    else
      mf["$family"]=0
      b=0
    fi
    if a="$(bench_sum_family_dir "$after_dir" "$family")"; then
      mf["$family"]=$(( ${mf["$family"]} | 1 ))
    else
      a=0
    fi
    mb["$family"]="$b"
    ma["$family"]="$a"
    md["$family"]="$(bench_delta "$b" "$a")"
  }
  metric_before() { printf '%s' "${mb[$1]:-0}"; }
  metric_after() { printf '%s' "${ma[$1]:-0}"; }
  metric_delta() { printf '%s' "${md[$1]:-0}"; }
  metric_found() { [[ "${mf[$1]:-0}" == "1" ]]; }

  local family
  for family in \
    nonoka_gateway_messages_published_total \
    nonoka_gateway_messages_pushed_total \
    nonoka_gateway_push_dropped_total \
    nonoka_gateway_control_dropped_total \
    nonoka_gateway_receipt_dropped_total \
    nonoka_msgworker_messages_consumed_total \
    nonoka_msgworker_messages_processed_total \
    nonoka_msgworker_push_attempts_total \
    nonoka_msgworker_push_failed_total \
    nonoka_msgworker_push_dropped_total \
    nonoka_msgworker_kafka_dlq_total \
    nonoka_msgworker_duplicate_receipt_repair_total; do
    metric_load "$family"
  done

  local gateway_push_delta gateway_published_delta consumed_delta processed_delta
  gateway_push_delta="$(metric_delta nonoka_gateway_messages_pushed_total)"
  gateway_published_delta="$(metric_delta nonoka_gateway_messages_published_total)"
  consumed_delta="$(metric_delta nonoka_msgworker_messages_consumed_total)"
  processed_delta="$(metric_delta nonoka_msgworker_messages_processed_total)"
  gateway_push_rate="$(awk -v p="$gateway_push_delta" -v d="$duration_sec" 'BEGIN { if (d > 0) printf "%.3f", p / d; else print 0 }')"

  local metrics_ok=1
  for family in \
    nonoka_gateway_messages_published_total \
    nonoka_gateway_messages_pushed_total \
    nonoka_msgworker_messages_consumed_total \
    nonoka_msgworker_messages_processed_total; do
    if ! metric_found "$family"; then
      metrics_ok=0
      add_failure "metric $family is missing from the snapshots"
    fi
    if awk -v d="$(metric_delta "$family")" 'BEGIN { exit !(d < 0) }'; then
      metrics_ok=0
      add_failure "metric $family moved backwards (reset?) delta=$(metric_delta "$family")"
    fi
  done

  local sends_ok=1 acks_ok=1 connections_ok=1 loads_ok=1 push_rate_ok=1
  local gateway_push_ok=1 publish_ok=1 processed_ok=1 drops_ok=1 dlq_ok=1 lag_ok=1
  (( total_sent > 0 )) || sends_ok=0
  (( expected_sends > 0 )) && awk -v d="$sent_deficit_pct" -v m="$DEFICIT_PCT_MAX" 'BEGIN { exit !(d <= m) }' || sends_ok=0
  awk -v a="$ack_ratio_pct" -v m="$ACK_RATIO_MIN" 'BEGIN { exit !(a >= m) }' || acks_ok=0
  awk -v a="$connect_ratio" -v m="$CONNECT_RATIO" 'BEGIN { exit !(a >= m) }' || connections_ok=0
  (( send_failures <= FAILURES_MAX && connect_failures <= FAILURES_MAX && auth_failures <= FAILURES_MAX )) || loads_ok=0
  awk -v r="$expected_push_rate" -v t="$target_rate" -v tol="$RATE_TOLERANCE" 'BEGIN { exit !(r >= t * tol) }' || push_rate_ok=0
  awk -v d="$gateway_push_delta" -v e="$expected_pushes" -v r="$PUSH_METRIC_RATIO" 'BEGIN { exit !(d >= e * r) }' || gateway_push_ok=0
  awk -v d="$gateway_published_delta" -v e="$total_sent" -v r="$PUBLISH_METRIC_RATIO" 'BEGIN { exit !(d >= e * r) }' || publish_ok=0
  awk -v d="$processed_delta" -v e="$total_sent" -v r="$PROCESSED_METRIC_RATIO" 'BEGIN { exit !(d >= e * r) }' || processed_ok=0
  awk -v d="$consumed_delta" -v e="$total_sent" -v r="$PROCESSED_METRIC_RATIO" 'BEGIN { exit !(d >= e * r) }' || processed_ok=0

  for family in \
    nonoka_gateway_push_dropped_total \
    nonoka_gateway_control_dropped_total \
    nonoka_gateway_receipt_dropped_total \
    nonoka_msgworker_push_dropped_total; do
    if awk -v d="$(metric_delta "$family")" 'BEGIN { exit !(d != 0) }'; then
      drops_ok=0
      add_failure "$family delta=$(metric_delta "$family") (want 0)"
    fi
  done
  if awk -v d="$(metric_delta nonoka_msgworker_kafka_dlq_total)" 'BEGIN { exit !(d != 0) }'; then
    dlq_ok=0
    add_failure "msgworker DLQ delta=$(metric_delta nonoka_msgworker_kafka_dlq_total) (want 0)"
  fi
  if [[ "$LAST_LAG" != "0" ]]; then
    lag_ok=0
    add_failure "Kafka lag after $name is $LAST_LAG"
  fi
  if (( metrics_ok == 0 )); then
    add_failure "core gateway/msgworker metrics unavailable"
  fi

  if (( sends_ok == 0 )); then add_failure "sent=$total_sent expected=$expected_sends deficit=${sent_deficit_pct}%"; fi
  if (( acks_ok == 0 )); then add_failure "publish ACK ratio ${ack_ratio_pct}% < ${ACK_RATIO_MIN}%"; fi
  if (( connections_ok == 0 )); then add_failure "active users $active_users/$USERS (${connect_ratio} < ${CONNECT_RATIO})"; fi
  if (( loads_ok == 0 )); then add_failure "client failures send=$send_failures connect=$connect_failures auth=$auth_failures"; fi
  if (( push_rate_ok == 0 )); then add_failure "scheduled push rate ${expected_push_rate}/s < target ${target_rate} * ${RATE_TOLERANCE}"; fi
  if (( gateway_push_ok == 0 )); then add_failure "gateway push delta $gateway_push_delta < expected $expected_pushes * ${PUSH_METRIC_RATIO}"; fi
  if (( publish_ok == 0 )); then add_failure "gateway publish/ACK delta $gateway_published_delta < sent $total_sent * ${PUBLISH_METRIC_RATIO}"; fi
  if (( processed_ok == 0 )); then add_failure "msgworker consumed/processed delta < sent $total_sent"; fi

  if (( ${#scenario_failures[@]} > 0 )); then
    status="fail"
  fi
  local failures_json='[]'
  if (( ${#scenario_failures[@]} > 0 )); then
    failures_json="$(printf '%s\n' "${scenario_failures[@]}" | jq -R . | jq -s .)"
  fi

  local metrics_json gates_json loadtest_json config_json
  metrics_json="$(jq -n \
    --argjson gateway_published_before "$(metric_before nonoka_gateway_messages_published_total)" \
    --argjson gateway_published_after "$(metric_after nonoka_gateway_messages_published_total)" \
    --argjson gateway_published_delta "$gateway_published_delta" \
    --argjson gateway_pushed_before "$(metric_before nonoka_gateway_messages_pushed_total)" \
    --argjson gateway_pushed_after "$(metric_after nonoka_gateway_messages_pushed_total)" \
    --argjson gateway_pushed_delta "$gateway_push_delta" \
    --argjson gateway_push_dropped "$(metric_delta nonoka_gateway_push_dropped_total)" \
    --argjson gateway_control_dropped "$(metric_delta nonoka_gateway_control_dropped_total)" \
    --argjson gateway_receipt_dropped "$(metric_delta nonoka_gateway_receipt_dropped_total)" \
    --argjson msgworker_consumed_delta "$consumed_delta" \
    --argjson msgworker_processed_delta "$processed_delta" \
    --argjson msgworker_push_attempts_delta "$(metric_delta nonoka_msgworker_push_attempts_total)" \
    --argjson msgworker_push_failed_delta "$(metric_delta nonoka_msgworker_push_failed_total)" \
    --argjson msgworker_push_dropped "$(metric_delta nonoka_msgworker_push_dropped_total)" \
    --argjson msgworker_dlq "$(metric_delta nonoka_msgworker_kafka_dlq_total)" \
    --argjson msgworker_duplicate_receipt_repair "$(metric_delta nonoka_msgworker_duplicate_receipt_repair_total)" \
    '{gateway:{published_ack:{before:$gateway_published_before,after:$gateway_published_after,delta:$gateway_published_delta},push:{before:$gateway_pushed_before,after:$gateway_pushed_after,delta:$gateway_pushed_delta},push_dropped:$gateway_push_dropped,control_dropped:$gateway_control_dropped,receipt_dropped:$gateway_receipt_dropped},msgworker:{consumed_delta:$msgworker_consumed_delta,processed_delta:$msgworker_processed_delta,push_attempts_delta:$msgworker_push_attempts_delta,push_failed_delta:$msgworker_push_failed_delta,push_dropped:$msgworker_push_dropped,dlq:$msgworker_dlq,duplicate_receipt_repair:$msgworker_duplicate_receipt_repair}}')"

  gates_json="$(jq -n \
    --argjson sends_ok "$(json_bool "$sends_ok")" \
    --argjson acks_ok "$(json_bool "$acks_ok")" \
    --argjson connections_ok "$(json_bool "$connections_ok")" \
    --argjson loads_ok "$(json_bool "$loads_ok")" \
    --argjson push_rate_ok "$(json_bool "$push_rate_ok")" \
    --argjson gateway_push_ok "$(json_bool "$gateway_push_ok")" \
    --argjson publish_ok "$(json_bool "$publish_ok")" \
    --argjson processed_ok "$(json_bool "$processed_ok")" \
    --argjson drops_ok "$(json_bool "$drops_ok")" \
    --argjson dlq_ok "$(json_bool "$dlq_ok")" \
    --argjson lag_ok "$(json_bool "$lag_ok")" \
    --argjson metrics_ok "$(json_bool "$metrics_ok")" \
    '{sends_ok:$sends_ok,acks_ok:$acks_ok,connections_ok:$connections_ok,client_failures_ok:$loads_ok,push_rate_ok:$push_rate_ok,gateway_push_ok:$gateway_push_ok,publish_ack_ok:$publish_ok,processed_ok:$processed_ok,drops_zero:$drops_ok,dlq_zero:$dlq_ok,lag_zero:$lag_ok,metrics_ok:$metrics_ok}')"

  loadtest_json="$(jq -n \
    --argjson total_sent "$total_sent" \
    --argjson total_acked "$total_acked" \
    --argjson active_users "$active_users" \
    --argjson expected_sends "$expected_sends" \
    --argjson sent_deficit "$sent_deficit" \
    --argjson sent_deficit_pct "$sent_deficit_pct" \
    --argjson ack_ratio_pct "$ack_ratio_pct" \
    --argjson send_failures "$send_failures" \
    --argjson connect_failures "$connect_failures" \
    --argjson auth_failures "$auth_failures" \
    --argjson duration_sec "$duration_sec" \
    '{total_sent:$total_sent,total_acked:$total_acked,active_users:$active_users,expected_sends:$expected_sends,sent_deficit:$sent_deficit,sent_deficit_pct:$sent_deficit_pct,ack_ratio_pct:$ack_ratio_pct,send_failures:$send_failures,connect_failures:$connect_failures,auth_failures:$auth_failures,duration_sec:$duration_sec}')"

  config_json="$(jq -n \
    --arg scenario "$name" \
    --argjson users "$USERS" \
    --argjson shards "$SHARDS" \
    --argjson rate "$rate" \
    --argjson auto_ack "$(json_bool "$auto_ack")" \
    --argjson target_push_rate "$target_rate" \
    --arg duration "$DURATION" \
    --arg warmup "$WARMUP" \
    --arg cooldown "$COOLDOWN" \
    '{scenario:$scenario,users:$users,shards:$shards,rate_per_user:$rate,auto_ack:$auto_ack,target_push_rate:$target_push_rate,duration:$duration,warmup:$warmup,cooldown:$cooldown}')"

  jq -n \
    --arg scenario "$name" \
    --arg status "$status" \
    --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --argjson config "$config_json" \
    --argjson loadtest "$loadtest_json" \
    --argjson throughput "$(jq -n \
      --argjson expected_pushes "$expected_pushes" \
      --argjson expected_push_rate "$expected_push_rate" \
      --argjson gateway_push_rate "$gateway_push_rate" \
      --argjson target_rate "$target_rate" \
      --argjson auto_ack "$(json_bool "$auto_ack")" \
      --argjson ack_ingress_estimate "$(awk -v a="$auto_ack" -v r="$expected_push_rate" 'BEGIN { if (a == 1) print r; else print 0 }')" \
      --argjson connect_ratio "$connect_ratio" \
      '{expected_pushes:$expected_pushes,expected_push_rate:$expected_push_rate,gateway_push_rate_over_measured_window:$gateway_push_rate,target_push_rate:$target_rate,ack_ingress_estimate:$ack_ingress_estimate,connect_ratio:$connect_ratio}')" \
    --argjson metrics "$metrics_json" \
    --argjson gates "$gates_json" \
    --argjson failures "$failures_json" \
    --arg lag_after "$LAST_LAG" \
    '{scenario:$scenario,status:$status,generated_at:$generated_at,config:$config,loadtest:$loadtest,throughput:$throughput,metrics:$metrics,gates:$gates,lag_after:$lag_after,failures:$failures}' \
    > "$scenario_dir/summary.json"

  {
    echo "# Perf gate: $name"
    echo
    echo "- Status: **$status**"
    echo "- Group: $USERS members, $SHARDS shards, target ${target_rate} push/s"
    echo "- Sent: $total_sent (deficit ${sent_deficit_pct}%), active users: $active_users"
    echo "- Publish ACK ratio: ${ack_ratio_pct}%"
    echo "- Expected fan-out: ${expected_push_rate}/s; gateway push delta: $gateway_push_delta"
    echo "- Kafka lag after run: $LAST_LAG"
    if [[ "$PROFILE" == "1" ]]; then
      echo "- CPU profiles: \`$scenario_dir/metrics/profiles/\` (${PROFILE_SECONDS}s); cgroup cpu.stat: \`$scenario_dir/metrics/cgroup/{before,after}/\`"
    fi
    echo
    echo "| Gate | Result |"
    echo "| --- | --- |"
    printf '| Sends complete | %s |\n' "$( (( sends_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| Publish ACKs | %s |\n' "$( (( acks_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| Active users | %s |\n' "$( (( connections_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| Client failures | %s |\n' "$( (( loads_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| 100k/50k push schedule | %s |\n' "$( (( push_rate_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| Gateway fan-out | %s |\n' "$( (( gateway_push_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| Gateway publish ACK | %s |\n' "$( (( publish_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| Msgworker processed | %s |\n' "$( (( processed_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| Zero drops | %s |\n' "$( (( drops_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| Zero DLQ | %s |\n' "$( (( dlq_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| Lag 0 | %s |\n' "$( (( lag_ok == 1 )) && echo PASS || echo FAIL )"
    printf '| Metrics present | %s |\n' "$( (( metrics_ok == 1 )) && echo PASS || echo FAIL )"
    echo
    if (( ${#scenario_failures[@]} > 0 )); then
      echo "## Failures"
      echo
      local failure
      for failure in "${scenario_failures[@]}"; do
        echo "- $failure"
      done
      echo
    fi
    echo "Artifacts: \`$scenario_dir/loadtest.log\`, \`$scenario_dir/loadtest/aggregate.json\`, \`$scenario_dir/metrics/\`."
  } > "$scenario_dir/summary.md"

  info "Scenario $name: $status (report $scenario_dir/summary.md)"
  [[ "$status" == "pass" ]]
}

write_overall_summary() {
  local -a reports=()
  local scenario status
  for scenario in push-100k ack-100k ack-50k; do
    if scenario_selected "$scenario" && [[ -f "$OUT_DIR/$scenario/summary.json" ]]; then
      reports+=("$OUT_DIR/$scenario/summary.json")
    fi
  done
  if (( ${#reports[@]} == 0 )); then
    return 0
  fi

  jq -s --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    '{generated_at:$generated_at,status:(if (map(.status) | all(. == "pass")) then "pass" else "fail" end),scenarios:.}' \
    "${reports[@]}" > "$OUT_DIR/summary.json"

  {
    echo "# Nonoka IM perf gates"
    echo
    echo "- Generated: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "- Stack: $BASE_URL (gateways: ${GATEWAYS:-$WS_URL})"
    echo "- Consumer group: \`$KAFKA_GROUP\`"
    echo
    echo "| Scenario | Status | Target push/s | Expected push/s | Gateway push/s | Sent | ACK ratio | Lag |"
    echo "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |"
    local report
    for report in "${reports[@]}"; do
      jq -r '[.scenario,.status,(.config.target_push_rate|tostring),(.throughput.expected_push_rate|tostring),(.throughput.gateway_push_rate_over_measured_window|tostring),(.loadtest.total_sent|tostring),(.loadtest.ack_ratio_pct|tostring),(.lag_after|tostring)] | @tsv' "$report" |
        awk -F'\t' '{ printf "| %s | %s | %s | %s | %s | %s | %s%% | %s |\n", $1, $2, $3, $4, $5, $6, $7, $8 }'
    done
    echo
    echo "ACK throughput is inferred from the scheduled group fan-out when AUTO_ACK=1;"
    echo "Nonoka exposes receipt/drop counters but no dedicated inbound-notify-ACK counter."
    echo
    echo "See each scenario directory for its loadtest log, per-shard JSON, aggregate and"
    echo "before/after Prometheus snapshots."
  } > "$OUT_DIR/summary.md"

  info "Overall summary: $OUT_DIR/summary.json and $OUT_DIR/summary.md"
}

main() {
  parse_args "$@"
  validate_env
  DURATION="$(normalize_duration "$DURATION")"
  WARMUP="$(normalize_duration "$WARMUP")"
  COOLDOWN="$(normalize_duration "$COOLDOWN")"

  if (( DRY_RUN == 1 )); then
    local profile_desc="off"
    if [[ "$PROFILE" == "1" ]]; then
      profile_desc="${PROFILE_SECONDS}s CPU profile + cgroup cpu.stat"
    fi
    cat <<EOF
Perf gates (dry run)
  base/ws:     $BASE_URL / ${GATEWAYS:-$WS_URL}
  users/shards: $USERS / $SHARDS (concurrency $SHARD_CONCURRENCY)
  duration:    $DURATION (warmup $WARMUP, cooldown $COOLDOWN)
  tokens:      $TOKENS_FILE (max age ${TOKEN_MAX_AGE_SECONDS}s, SKIP_SETUP=$SKIP_SETUP)
  group topic: ${GROUP_TOPIC:-<created once>}
  kafka gate:  $KAFKA_GROUP container=${KAFKA_CONTAINER:-auto} bootstrap=${KAFKA_BOOTSTRAP:-auto}
  metrics:     ${METRICS_URLS:-auto-discover}
  profiles:    $profile_desc
  output:      $OUT_DIR
EOF
    for name in push-100k ack-100k ack-50k; do
      if scenario_selected "$name"; then
        read -r rate ack _target <<< "$(scenario_rate "$name")"
        target="$(awk -v r="$rate" -v u="$USERS" 'BEGIN { printf "%.0f", r * u * u }')"
        printf '  %-10s RATE=%s AUTO_ACK=%s target=%s push/s\n' "$name" "$rate" "$ack" "$target"
      fi
    done
    exit 0
  fi

  build_loadtest
  check_base_url
  bench_init_docker
  DOCKER_OK="$BENCH_DOCKER_OK"
  prepare_run_tokens
  ensure_group

  if ! bench_capture_metrics "$OUT_DIR/metrics/probe"; then
    fail "no /metrics endpoint reachable; set METRICS_URLS or start the stack"
  fi

  local name rate ack target
  for name in push-100k ack-100k ack-50k; do
    scenario_selected "$name" || continue
    read -r rate ack _target <<< "$(scenario_rate "$name")"
    target="$(awk -v r="$rate" -v u="$USERS" 'BEGIN { printf "%.0f", r * u * u }')"
    if run_scenario "$name" "$rate" "$ack" "$target"; then
      :
    else
      FAILED=1
    fi
  done

  write_overall_summary
  if (( FAILED == 1 )); then
    fail "one or more perf gates failed; see $OUT_DIR/summary.md"
  fi
  info "All selected perf gates passed"
}

main "$@"
