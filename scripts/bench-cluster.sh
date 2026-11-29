#!/usr/bin/env bash
#
# bench-cluster.sh — repeatable benchmark matrix for the cluster/scale stack.
#
# Expected stack (already running; this script never starts or restarts
# containers): nginx load balancer on :18000 -> 2 gateways, 3 msgworkers,
# Redis Cluster and a 3-node MongoDB replica set.
#
# Matrix (fixed defaults):
#   p2p   1000 users @ 1   msg/s/user, 20s, warmup 3s, cooldown 5s
#   p2p    300 users @ 2   msg/s/user, 20s, warmup 3s, cooldown 5s
#   group  100 users @ 2   msg/s/user, 20s, warmup 3s, cooldown 5s
#   group  500 users @ 0.1 msg/s/user, 20s, warmup 3s, cooldown 5s  (GROUP500=1)
#
# Before every scenario the script waits for Kafka consumer-group lag 0 when a
# running Kafka container and the msgworker-group are discoverable. Gateway and
# msgworker /metrics snapshots are captured before/after each run when
# reachable. JSON reports and snapshots go to
# test/loadtest/reports/cluster-<timestamp>/.
#
# The default matrix is deliberately aggressive: with production durability
# (MongoDB majority + journal, Kafka acks=all) a 12 vCPU shared host saturates
# the 3-node MongoDB write path before p2p-1000 @ 1 or group-100 @ 2. Use
# SCENARIOS to run a sustainable subset, and REQUIRE_LAG_ZERO=1 so a run that
# cannot drain fails instead of contaminating the next one.
#
# Environment:
#   BASE_URL            HTTP API through nginx          (http://127.0.0.1:18000)
#   WS_URL              WebSocket through nginx         (ws://127.0.0.1:18000/ws)
#   TOKENS_FILE         cached userID,token CSV         (/tmp/nonoka-cluster-tokens.csv)
#   USERS               users created by -setup-only    (1000)
#   SETUP_ONLY=1        create/refresh tokens, then exit
#   SKIP_SETUP=1        reuse TOKENS_FILE; never register users
#   GROUP500=1          add the optional 500-user group scenario
#   SCENARIOS=a,b       run only the named scenarios (default: all fixed ones)
#   OUT_DIR             report directory                (test/loadtest/reports/cluster-<ts>)
#   BIN                 loadtest binary                 (<repo>/bin/loadtest)
#
#   DURATION            measured window                 (20s)
#   WARMUP              pre-measurement window          (3s)
#   COOLDOWN            post-test drain window          (5s)
#   MSG_SIZE            payload bytes                   (128)
#   MODE                raw or sdk                      (raw)
#   GATEWAYS            comma-separated WS gateways; overrides WS_URL
#   SETUP_CONCURRENCY   concurrent register/login        (8)
#
#   KAFKA_GROUP         consumer group                  (msgworker-group)
#   KAFKA_CONTAINER     Kafka container name            (auto-discovered)
#   KAFKA_BOOTSTRAP     bootstrap inside the container  (auto: localhost:19092, :9092)
#   LAG_WAIT_TIMEOUT    seconds to wait for lag 0       (120)
#   LAG_POLL_INTERVAL   poll interval in seconds        (2)
#   REQUIRE_LAG_ZERO=1  fail instead of warning on timeout
#
#   METRICS_URLS        comma-separated name=url entries; disables auto-discovery
#                       (default: gateways on :8001/:8002 plus docker-discovered
#                       published ports, with docker-exec fallback for msgworkers)
#   METRICS_DISCOVER=0  disable docker-based metrics discovery
#   DRY_RUN=1           print the plan/commands only; no build, network, Docker,
#                       setup or benchmark commands are executed
#
# Usage:
#   ./scripts/bench-cluster.sh
#   SCENARIOS=p2p-300u-rate2 USERS=300 REQUIRE_LAG_ZERO=1 ./scripts/bench-cluster.sh
#   GROUP500=1 ./scripts/bench-cluster.sh
#   SKIP_SETUP=1 ./scripts/bench-cluster.sh
#   METRICS_URLS='gw1=http://127.0.0.1:8001/metrics,gw2=http://127.0.0.1:8002/metrics' \
#     ./scripts/bench-cluster.sh
#   DRY_RUN=1 ./scripts/bench-cluster.sh
#
# The script does not run the benchmark in dry-run mode. A real run can take
# several minutes (token setup for 1000 users + 3-4 measured windows).
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

BIN="${BIN:-$ROOT/bin/loadtest}"
BASE_URL="${BASE_URL:-http://127.0.0.1:18000}"
WS_URL="${WS_URL:-ws://127.0.0.1:18000/ws}"
TOKENS_FILE="${TOKENS_FILE:-/tmp/nonoka-cluster-tokens.csv}"
USERS="${USERS:-1000}"
SETUP_ONLY="${SETUP_ONLY:-0}"
SKIP_SETUP="${SKIP_SETUP:-0}"
GROUP500="${GROUP500:-0}"
SCENARIOS="${SCENARIOS:-}"

DURATION="${DURATION:-20s}"
WARMUP="${WARMUP:-3s}"
COOLDOWN="${COOLDOWN:-5s}"
MSG_SIZE="${MSG_SIZE:-128}"
MODE="${MODE:-raw}"
GATEWAYS="${GATEWAYS:-}"
SETUP_CONCURRENCY="${SETUP_CONCURRENCY:-8}"

OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/cluster-$(date +%Y%m%d-%H%M%S)}"

KAFKA_GROUP="${KAFKA_GROUP:-msgworker-group}"
KAFKA_CONTAINER="${KAFKA_CONTAINER:-}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-}"
LAG_WAIT_TIMEOUT="${LAG_WAIT_TIMEOUT:-120}"
LAG_POLL_INTERVAL="${LAG_POLL_INTERVAL:-2}"
REQUIRE_LAG_ZERO="${REQUIRE_LAG_ZERO:-0}"

METRICS_URLS="${METRICS_URLS:-}"
METRICS_DISCOVER="${METRICS_DISCOVER:-1}"
DRY_RUN="${DRY_RUN:-0}"

# Required tokens depend on the selected scenarios. The default matrix needs
# 1000; a focused SCENARIOS run only needs the largest selected user count.
REQUIRED_USERS=1000

DOCKER_OK=0
KAFKA_CONTAINER_OK=""
KAFKA_BOOTSTRAP_OK=""
LAG_STATE="unknown" # unknown | unavailable
METRICS_WARNED=0
METRICS_SEEN=" "

REPORT_COUNT=0
REPORT_NAMES=()
REPORT_PATHS=()

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

warn() {
  echo "WARNING: $*" >&2
}

info() {
  echo "==> $*"
}

# Bound external calls (docker exec can otherwise hang on a broken broker).
with_timeout() {
  local seconds="$1"
  shift
  if command -v timeout >/dev/null 2>&1; then
    timeout "$seconds" "$@"
  else
    "$@"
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

scenario_selected() {
  local name="$1"
  [[ -z "$SCENARIOS" ]] && return 0
  [[ ",${SCENARIOS//[[:space:]]/}," == *",$name,"* ]]
}

group500_selected() {
  if [[ -n "$SCENARIOS" ]]; then
    scenario_selected group-500u-rate0.1
  else
    [[ "$GROUP500" == "1" ]]
  fi
}

scenario_required_users() {
  case "$1" in
    p2p-1000u-rate1) echo 1000 ;;
    p2p-300u-rate2) echo 300 ;;
    group-100u-rate2) echo 100 ;;
    group-500u-rate0.1) echo 500 ;;
    *) echo 0 ;;
  esac
}

validate_env() {
  case "$SKIP_SETUP" in 0|1) ;; *) fail "SKIP_SETUP must be 0 or 1 (got '$SKIP_SETUP')" ;; esac
  case "$SETUP_ONLY" in 0|1) ;; *) fail "SETUP_ONLY must be 0 or 1 (got '$SETUP_ONLY')" ;; esac
  case "$GROUP500" in 0|1) ;; *) fail "GROUP500 must be 0 or 1 (got '$GROUP500')" ;; esac
  case "$DRY_RUN" in 0|1) ;; *) fail "DRY_RUN must be 0 or 1 (got '$DRY_RUN')" ;; esac
  case "$REQUIRE_LAG_ZERO" in 0|1) ;; *) fail "REQUIRE_LAG_ZERO must be 0 or 1 (got '$REQUIRE_LAG_ZERO')" ;; esac
  case "$METRICS_DISCOVER" in 0|1) ;; *) fail "METRICS_DISCOVER must be 0 or 1 (got '$METRICS_DISCOVER')" ;; esac

  [[ "$USERS" =~ ^[0-9]+$ ]] || fail "USERS must be a positive integer (got '$USERS')"
  if (( USERS < 1 )); then
    fail "USERS must be >= 1 (got '$USERS')"
  fi
  case "$MODE" in raw|sdk) ;; *) fail "MODE must be raw or sdk (got '$MODE')" ;; esac
  [[ "$SETUP_CONCURRENCY" =~ ^[0-9]+$ ]] || fail "SETUP_CONCURRENCY must be a positive integer"
  if (( SETUP_CONCURRENCY < 1 )); then
    fail "SETUP_CONCURRENCY must be >= 1"
  fi
  [[ "$MSG_SIZE" =~ ^[0-9]+$ ]] || fail "MSG_SIZE must be an integer (got '$MSG_SIZE')"
  if (( MSG_SIZE < 1 )); then
    fail "MSG_SIZE must be >= 1"
  fi
  [[ "$LAG_WAIT_TIMEOUT" =~ ^[0-9]+$ ]] || fail "LAG_WAIT_TIMEOUT must be an integer number of seconds"
  [[ "$LAG_POLL_INTERVAL" =~ ^[0-9]+$ ]] || fail "LAG_POLL_INTERVAL must be an integer number of seconds"
  if (( LAG_POLL_INTERVAL < 1 )); then
    fail "LAG_POLL_INTERVAL must be >= 1"
  fi

  if [[ -n "$SCENARIOS" ]]; then
    local item
    local -a items=()
    IFS=',' read -r -a items <<< "$SCENARIOS"
    for item in "${items[@]}"; do
      item="${item//[[:space:]]/}"
      [[ -n "$item" ]] || fail "SCENARIOS contains an empty entry"
      case "$item" in
        p2p-1000u-rate1|p2p-300u-rate2|group-100u-rate2|group-500u-rate0.1) ;;
        *) fail "unknown scenario '$item' in SCENARIOS (want p2p-1000u-rate1, p2p-300u-rate2, group-100u-rate2, group-500u-rate0.1)" ;;
      esac
    done
  fi

  REQUIRED_USERS=0
  local name n
  for name in p2p-1000u-rate1 p2p-300u-rate2 group-100u-rate2; do
    if scenario_selected "$name"; then
      n="$(scenario_required_users "$name")"
      if (( n > REQUIRED_USERS )); then
        REQUIRED_USERS="$n"
      fi
    fi
  done
  if group500_selected && (( 500 > REQUIRED_USERS )); then
    REQUIRED_USERS=500
  fi
  if (( REQUIRED_USERS == 0 )); then
    REQUIRED_USERS=1000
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

init_docker() {
  DOCKER_OK=0
  if command -v docker >/dev/null 2>&1 && with_timeout 5 docker ps >/dev/null 2>&1; then
    DOCKER_OK=1
  fi
}

# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------

build_loadtest() {
  command -v go >/dev/null 2>&1 || fail "Go toolchain not found in PATH; cannot build bin/loadtest"

  local stale=0
  if [[ ! -x "$BIN" ]]; then
    stale=1
    info "bin/loadtest is missing; building it"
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

    if (( stale == 0 )); then
      if [[ "$ROOT/go.mod" -nt "$BIN" ]] || { [[ -f "$ROOT/go.sum" ]] && [[ "$ROOT/go.sum" -nt "$BIN" ]]; }; then
        stale=1
        info "go.mod/go.sum changed; rebuilding $BIN"
      fi
    fi
  fi

  if (( stale == 1 )); then
    mkdir -p "$(dirname -- "$BIN")"
    if ! (cd "$ROOT" && go build -o "$BIN" ./test/loadtest); then
      fail "failed to build ./test/loadtest into $BIN"
    fi
  fi
}

# ---------------------------------------------------------------------------
# Reachability and token pool
# ---------------------------------------------------------------------------

check_base_url() {
  command -v curl >/dev/null 2>&1 || fail "curl is required for the reachability check and metrics snapshots"
  if ! curl -sS --max-time 5 -o /dev/null "$BASE_URL"; then
    fail "cannot reach $BASE_URL. Start the cluster stack first (nginx on :18000) or set BASE_URL/WS_URL to a running endpoint."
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
      gsub(/^[[:space:]]+|[[:space:]]+$/, "", uid)
      gsub(/^[[:space:]]+|[[:space:]]+$/, "", tok)
      if (uid ~ /^[0-9]+$/ && uid > 0 && tok != "") {
        n++
      }
    }
    END { print n + 0 }
  ' "$file" 2>/dev/null || echo 0
}

setup_tokens() {
  if [[ "$SKIP_SETUP" == "1" ]]; then
    info "SKIP_SETUP=1: reusing token pool at $TOKENS_FILE"
    return 0
  fi

  command -v "$BIN" >/dev/null 2>&1 || [[ -x "$BIN" ]] || fail "loadtest binary not found at $BIN"
  mkdir -p "$(dirname -- "$TOKENS_FILE")"

  info "Setting up $USERS tokens through $BASE_URL (outside the measured window)"
  if ! "$BIN" \
    -setup-only \
    -base-url "$BASE_URL" \
    -users "$USERS" \
    -setup-concurrency "$SETUP_CONCURRENCY" \
    -timeout 10s \
    -tokens-out "$TOKENS_FILE"; then
    fail "token setup failed for $USERS users; is the API at $BASE_URL reachable?"
  fi

  if [[ ! -f "$TOKENS_FILE" ]]; then
    fail "setup reported success but $TOKENS_FILE does not exist"
  fi
}

ensure_tokens() {
  [[ -f "$TOKENS_FILE" ]] || fail "tokens file not found: $TOKENS_FILE. Run once with SKIP_SETUP=0 (default) or fix TOKENS_FILE."

  local have
  have="$(count_tokens "$TOKENS_FILE")"
  if (( have < REQUIRED_USERS )); then
    fail "tokens file $TOKENS_FILE has $have usable userID,token pairs, but the matrix needs at least $REQUIRED_USERS. Re-run with SKIP_SETUP=0 (and USERS>=$REQUIRED_USERS) or point TOKENS_FILE at a populated pool. JWTs also expire (about 1h in the demo configs)."
  fi
  info "Token pool OK: $have usable tokens (matrix needs >= $REQUIRED_USERS)"
}

# ---------------------------------------------------------------------------
# Kafka consumer lag gate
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

# Prints the describe output on success, returns 2 when the group is missing,
# and 1 when the container/CLI/bootstrap cannot be queried.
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
          KAFKA_BOOTSTRAP_OK="$bootstrap"
          break
        fi
        if (( rc == 2 )); then
          warn "consumer group '$KAFKA_GROUP' was not found in $KAFKA_CONTAINER_OK; skipping Kafka lag wait"
          LAG_STATE="unavailable"
          return 0
        fi
      done

      if [[ -z "$KAFKA_BOOTSTRAP_OK" ]]; then
        warn "unable to query consumer group '$KAFKA_GROUP' in $KAFKA_CONTAINER_OK (tried kafka-consumer-groups and bootstrap candidates); skipping Kafka lag wait"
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
        warn "failed to query Kafka consumer lag; skipping lag wait for the remaining runs"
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
# Metrics snapshots
# ---------------------------------------------------------------------------

# Emits one target line: name|url|container. Empty url means docker-exec only.
emit_metric_target() {
  local n="$1"
  local u="$2"
  local c="$3"
  local key

  # Prefer dedupe by URL so the same published port is not captured twice.
  if [[ -n "$u" ]]; then
    key="url:$u"
  else
    key="exec:$n:$c"
  fi
  case "$METRICS_SEEN" in
    *"|$key|"*) return 0 ;;
  esac
  METRICS_SEEN="$METRICS_SEEN|$key|"
  printf '%s|%s|%s\n' "$n" "$u" "$c"
}

metrics_targets() {
  local name url host_port mapping has_port item
  local -a items=()
  local -a mappings=()
  METRICS_SEEN=" "

  if [[ -n "$METRICS_URLS" ]]; then
    IFS=',' read -r -a items <<< "$METRICS_URLS"
    local idx=0
    for item in "${items[@]}"; do
      item="$(printf '%s' "$item" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')"
      [[ -z "$item" ]] && continue
      idx=$((idx + 1))
      if [[ "$item" == *=* ]]; then
        name="${item%%=*}"
        url="${item#*=}"
      else
        name="metrics-$idx"
        url="$item"
      fi
      emit_metric_target "$name" "$url" ""
    done
    return 0
  fi

  # Discover running cluster containers first so published-port targets keep
  # their container name for the docker-exec fallback. Fall back to the known
  # repo scale gateway ports when discovery finds nothing (or docker is off).
  if (( DOCKER_OK == 1 )) && [[ "$METRICS_DISCOVER" == "1" ]]; then
    while IFS=$'\t' read -r name ports; do
      [[ -z "$name" ]] && continue
      case "$name" in
        *gateway*|*msgworker*) ;;
        *) continue ;;
      esac

      has_port=0
      if [[ -n "$ports" && "$ports" != "-" ]]; then
        IFS=',' read -r -a mappings <<< "$ports"
        for mapping in "${mappings[@]}"; do
          host_port="$(printf '%s' "$mapping" | sed -n 's/.*:\([0-9][0-9]*\)->.*/\1/p')"
          [[ -z "$host_port" ]] && continue
          emit_metric_target "${name}-${host_port}" "http://127.0.0.1:${host_port}/metrics" "$name"
          has_port=1
        done
      fi

      # No published port: read metrics from inside the container instead.
      if (( has_port == 0 )); then
        emit_metric_target "$name" "" "$name"
      fi
    done < <(with_timeout 5 docker ps --format '{{.Names}}\t{{.Ports}}' 2>/dev/null)
  fi

  # Repo scale stack publishes the two gateway HTTP ports; /metrics is served
  # on the same listener as the API. Deduped by URL when discovery already
  # found the same endpoint.
  emit_metric_target "gateway-1" "http://127.0.0.1:8001/metrics" ""
  emit_metric_target "gateway-2" "http://127.0.0.1:8002/metrics" ""
}

capture_one_metrics() {
  local file="$1"
  local url="$2"
  local container="$3"
  local port

  if [[ -n "$url" ]]; then
    if curl -fsS --max-time 3 -o "$file.tmp" "$url" 2>/dev/null && [[ -s "$file.tmp" ]]; then
      mv "$file.tmp" "$file"
      return 0
    fi
    rm -f "$file.tmp"
  fi

  if [[ -n "$container" ]] && (( DOCKER_OK == 1 )); then
    port=9001
    case "$container" in
      *gateway*) port=8000 ;;
    esac
    if with_timeout 5 docker exec "$container" sh -c \
      "wget -qO- http://127.0.0.1:$port/metrics 2>/dev/null || curl -fsS http://127.0.0.1:$port/metrics 2>/dev/null" \
      > "$file.tmp" 2>/dev/null && [[ -s "$file.tmp" ]]; then
      mv "$file.tmp" "$file"
      return 0
    fi
    rm -f "$file.tmp"
  fi

  return 1
}

capture_metrics() {
  local scenario="$1"
  local phase="$2"
  local dir="$OUT_DIR/metrics/$scenario-$phase"
  local log="$OUT_DIR/metrics/$scenario-$phase-availability.log"
  local captured=0
  local total=0
  local name url container safe

  mkdir -p "$dir"
  : > "$log"

  while IFS='|' read -r name url container; do
    [[ -z "$name" ]] && continue
    total=$((total + 1))
    safe="$(printf '%s' "$name" | tr -c 'A-Za-z0-9._-' '_')"

    if capture_one_metrics "$dir/$safe.prom" "$url" "$container"; then
      captured=$((captured + 1))
      printf 'OK   %s %s\n' "$name" "${url:-docker-exec:$container}" >> "$log"
    else
      printf 'FAIL %s %s\n' "$name" "${url:-docker-exec:$container}" >> "$log"
    fi
  done < <(metrics_targets)

  if (( total == 0 )); then
    warn "no metrics endpoints discovered; set METRICS_URLS=name=url,... to capture /metrics snapshots"
    return 0
  fi

  info "Metrics $phase for $scenario: $captured/$total endpoint(s) captured"
  if (( captured == 0 )) && (( METRICS_WARNED == 0 )); then
    warn "no /metrics endpoint was reachable; snapshots are skipped (details: $log; set METRICS_URLS to override)"
    METRICS_WARNED=1
  fi
}

# ---------------------------------------------------------------------------
# Benchmark matrix
# ---------------------------------------------------------------------------

run_case() {
  local chat="$1"
  local users="$2"
  local rate="$3"
  local name="$4"
  local out="$OUT_DIR/$name.json"
  local -a args=(
    -mode "$MODE"
    -chat-mode "$chat"
    -users "$users"
    -msg-rate "$rate"
    -msg-size "$MSG_SIZE"
    -duration "$DURATION"
    -warmup "$WARMUP"
    -cooldown "$COOLDOWN"
    -tokens-file "$TOKENS_FILE"
    -base-url "$BASE_URL"
    -out "$out"
  )

  if [[ -n "$GATEWAYS" ]]; then
    args+=(-gateways "$GATEWAYS")
  else
    args+=(-ws-url "$WS_URL")
  fi

  wait_for_kafka_lag
  capture_metrics "$name" before

  info "Running $name (chat=$chat users=$users rate=${rate}/s duration=$DURATION warmup=$WARMUP cooldown=$COOLDOWN)"
  if ! "$BIN" "${args[@]}"; then
    fail "$name failed; partial report (if any): $out"
  fi

  capture_metrics "$name" after
  info "Report: $out"

  REPORT_NAMES[$REPORT_COUNT]="$name"
  REPORT_PATHS[$REPORT_COUNT]="$out"
  REPORT_COUNT=$((REPORT_COUNT + 1))
}

run_matrix() {
  if scenario_selected p2p-1000u-rate1; then
    run_case p2p 1000 1 p2p-1000u-rate1
  fi
  if scenario_selected p2p-300u-rate2; then
    run_case p2p 300 2 p2p-300u-rate2
  fi
  if scenario_selected group-100u-rate2; then
    run_case group 100 2 group-100u-rate2
  fi
  # GROUP500=1 only adds the scenario to the default matrix; an explicit
  # SCENARIOS list selects exactly what it names.
  if group500_selected; then
    run_case group 500 0.1 group-500u-rate0.1
  fi
}

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

extract_report_row() {
  local file="$1"

  if command -v jq >/dev/null 2>&1; then
    jq -r '[
      (.users // 0),
      (.duration_sec // 0),
      (.total_sent // 0),
      (.total_acked // 0),
      (.total_pushed // 0),
      (.total_receipts // 0),
      (.ack_latency_ms.p99_ms // 0),
      (.push_latency_ms.p99_ms // 0),
      (.receipt_latency_ms.p99_ms // 0)
    ] | @tsv' "$file"
    return 0
  fi

  if command -v python3 >/dev/null 2>&1; then
    python3 - "$file" <<'PY'
import json
import sys


def num(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


try:
    with open(sys.argv[1], encoding="utf-8") as handle:
        data = json.load(handle)
except Exception:
    data = {}


def latency(name):
    section = data.get(name) or {}
    return num(section.get("p99_ms", 0))


row = [
    int(num(data.get("users", 0))),
    num(data.get("duration_sec", 0)),
    int(num(data.get("total_sent", 0))),
    int(num(data.get("total_acked", 0))),
    int(num(data.get("total_pushed", 0))),
    int(num(data.get("total_receipts", 0))),
    latency("ack_latency_ms"),
    latency("push_latency_ms"),
    latency("receipt_latency_ms"),
]
print("\t".join(str(value) for value in row))
PY
    return 0
  fi

  return 1
}

print_summary() {
  local summary="$OUT_DIR/summary.tsv"
  local i=0
  local name out row

  printf 'scenario\tusers\tduration_sec\ttotal_sent\ttotal_acked\ttotal_pushed\ttotal_receipts\tack_p99_ms\tpush_p99_ms\treceipt_p99_ms\n' > "$summary"

  while (( i < REPORT_COUNT )); do
    name="${REPORT_NAMES[$i]}"
    out="${REPORT_PATHS[$i]}"
    if [[ -f "$out" ]] && row="$(extract_report_row "$out")"; then
      printf '%s\t%s\n' "$name" "$row" >> "$summary"
    else
      warn "cannot parse report $out (missing file or no jq/python3); skipping it in the summary"
    fi
    i=$((i + 1))
  done

  echo
  echo "================ Cluster Benchmark Summary ================"
  awk -F'\t' '
    BEGIN {
      printf "%-26s %6s %13s %7s %10s %10s %10s %10s %12s\n",
        "Scenario", "Users", "Throughput", "ACK %", "Push/Sent", "Receipt %", "ACK p99", "Push p99", "Receipt p99"
      printf "%-26s %6s %13s %7s %10s %10s %10s %10s %12s\n",
        "", "", "msg/s", "", "x", "", "ms", "ms", "ms"
    }
    NR == 1 { next }
    {
      scenario = $1
      users = $2
      duration = $3
      sent = $4
      acked = $5
      pushed = $6
      receipts = $7
      ack_p99 = $8
      push_p99 = $9
      receipt_p99 = $10

      throughput = (duration > 0) ? sent / duration : 0
      ack_ratio = (sent > 0) ? (acked / sent) * 100 : 0
      push_ratio = (sent > 0) ? pushed / sent : 0
      receipt_ratio = (sent > 0) ? (receipts / sent) * 100 : 0

      printf "%-26s %6d %13.1f %6.2f%% %10.2f %9.2f%% %10.2f %10.2f %12.2f\n",
        scenario, users, throughput, ack_ratio, push_ratio, receipt_ratio,
        ack_p99, push_p99, receipt_p99
    }
  ' "$summary"

  echo
  printf 'Throughput = total_sent / duration_sec. Push/Sent is a fan-out ratio (P2P expects ~2x, group ~members).\n'
  printf 'Reports and raw metrics: %s\n' "$OUT_DIR"
}

# ---------------------------------------------------------------------------
# Dry run / startup
# ---------------------------------------------------------------------------

print_plan() {
  local duration warmup cooldown

  duration="$(normalize_duration "$DURATION")"
  warmup="$(normalize_duration "$WARMUP")"
  cooldown="$(normalize_duration "$COOLDOWN")"

  info "DRY RUN: no build, HTTP/Docker checks, token setup or benchmark will run"
  echo "  base URL:    $BASE_URL"
  if [[ -n "$GATEWAYS" ]]; then
    echo "  gateways:    $GATEWAYS"
  else
    echo "  ws URL:      $WS_URL"
  fi
  if [[ -n "$SCENARIOS" ]]; then
    echo "  scenarios:   $SCENARIOS"
  else
    echo "  scenarios:   default matrix (GROUP500=$GROUP500)"
  fi
  echo "  tokens:      $TOKENS_FILE (users=$USERS, required=$REQUIRED_USERS, skip_setup=$SKIP_SETUP, setup_only=$SETUP_ONLY)"
  echo "  reports:     $OUT_DIR"
  echo "  durations:   duration=$duration warmup=$warmup cooldown=$cooldown"
  echo "  kafka gate:  group=$KAFKA_GROUP container=${KAFKA_CONTAINER:-<auto>} timeout=${LAG_WAIT_TIMEOUT}s"
  echo "  metrics:     ${METRICS_URLS:-auto-discovered (gateway :8001/:8002 + docker)}"
  echo
  echo "Planned commands:"

  if [[ "$SKIP_SETUP" != "1" ]]; then
    printf '  %q -setup-only -base-url %q -users %q -setup-concurrency %q -timeout 10s -tokens-out %q\n' \
      "$BIN" "$BASE_URL" "$USERS" "$SETUP_CONCURRENCY" "$TOKENS_FILE"
  fi

  if scenario_selected p2p-1000u-rate1; then
    echo "  p2p-1000u-rate1:   $BIN -chat-mode p2p   -users 1000 -msg-rate 1   -duration $duration -warmup $warmup -cooldown $cooldown"
  fi
  if scenario_selected p2p-300u-rate2; then
    echo "  p2p-300u-rate2:    $BIN -chat-mode p2p   -users 300  -msg-rate 2   -duration $duration -warmup $warmup -cooldown $cooldown"
  fi
  if scenario_selected group-100u-rate2; then
    echo "  group-100u-rate2:  $BIN -chat-mode group -users 100  -msg-rate 2   -duration $duration -warmup $warmup -cooldown $cooldown"
  fi
  if group500_selected; then
    echo "  group-500u-rate0.1: $BIN -chat-mode group -users 500 -msg-rate 0.1 -duration $duration -warmup $warmup -cooldown $cooldown"
  fi
  echo
  echo "Set DRY_RUN=0 (default) to execute."
}

main() {
  parse_args "$@"
  validate_env

  DURATION="$(normalize_duration "$DURATION")"
  WARMUP="$(normalize_duration "$WARMUP")"
  COOLDOWN="$(normalize_duration "$COOLDOWN")"

  info "nonoka cluster benchmark"
  info "BASE_URL=$BASE_URL WS_URL=${GATEWAYS:-$WS_URL}"
  info "TOKENS_FILE=$TOKENS_FILE USERS=$USERS SKIP_SETUP=$SKIP_SETUP SETUP_ONLY=$SETUP_ONLY"
  info "OUT_DIR=$OUT_DIR"

  if [[ "$DRY_RUN" == "1" ]]; then
    info "docker: not probed (dry run)"
    print_plan
    exit 0
  fi

  init_docker
  if (( DOCKER_OK == 1 )); then
    info "docker: available (Kafka lag gate and metrics discovery enabled)"
  else
    info "docker: unavailable (Kafka lag gate and metrics discovery will be skipped)"
  fi

  build_loadtest
  check_base_url
  setup_tokens

  if [[ "$SETUP_ONLY" == "1" ]]; then
    local have
    have="$(count_tokens "$TOKENS_FILE")"
    info "SETUP_ONLY=1 complete: $have usable tokens in $TOKENS_FILE"
    exit 0
  fi

  ensure_tokens

  mkdir -p "$OUT_DIR"
  info "Reports: $OUT_DIR"
  echo

  run_matrix
  print_summary

  echo
  info "Cluster benchmark complete."
}

main "$@"
