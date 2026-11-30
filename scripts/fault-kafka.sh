#!/usr/bin/env bash
#
# fault-kafka.sh — kill one broker of a 3-broker Kafka cluster while a group
# load test is running, then prove the consumer group rebalanced, the backlog
# drained and the gateway/msgworker did not silently drop work.
#
# The script never fabricates a result: every gate is computed from the Kafka
# consumer-group CLI, Docker container state and Prometheus /metrics snapshots.
# A missing dependency or unreachable metric endpoint fails the run by default.
#
# Topology:
#   deploy/compose/kafka-ha.yml (3 KRaft brokers, RF=3, min.insync.replicas=2)
#   host ports 39092/39093/39094, internal bootstrap <broker>:19092
#
# Environment:
#   COMPOSE_FILE              compose file                     (deploy/compose/kafka-ha.yml)
#   COMPOSE_PROJECT_NAME      compose project                 (nonoka-im-kafka-ha)
#   KAFKA_BOOTSTRAP           bootstrap used inside a broker  (kafka-ha-1:19092,kafka-ha-2:19092,kafka-ha-3:19092)
#   TOPIC                     HA topic to validate           (im-messages)
#   GROUP                     consumer group                 (msgworker-group)
#   TARGET_SERVICE            broker service to kill         (kafka-ha-2)
#   ADMIN_SERVICE             broker used for Kafka CLI      (kafka-ha-3)
#   KAFKA_ADMIN_CONTAINER     explicit admin container ID/name (overrides discovery)
#   TARGET_CONTAINER          explicit broker container to kill
#   KAFKA_CLI_PREFIX          CLI prefix; default runs `docker exec <admin>`;
#                             set to "" to use host-installed Kafka CLI
#   REQUIRE_HA_TOPIC=1        fail unless topic RF>=3 and min.insync.replicas>=2
#   REQUIRE_BROKERS=3         expected broker count (0 disables the check)
#   RECOVERY_TIMEOUT          seconds to wait for Stable + lag 0 (240)
#   STABLE_SECONDS            consecutive stable observations      (8)
#   POLL_INTERVAL             poll interval seconds                (2)
#   LOAD_READY_TIMEOUT        seconds to wait for first group offsets (420)
#   LOAD_SETTLE_SECONDS       wait after activity before killing    (15)
#   BROKER_DOWN_SECONDS       keep the broker down while load runs (0)
#   POST_RECOVERY_SETTLE      wait after lag 0 before metrics       (5)
#   REQUIRE_REBALANCE=1       fail if no rebalance was observed     (0)
#   RESTART_BROKER=1          restart the killed broker at the end   (1)
#   REQUIRE_METRICS=1         fail when /metrics cannot be checked  (1)
#   METRICS_URLS              name=url[,name=url] (disables discovery)
#   METRICS_DISCOVER=1        docker ps discovery for app containers
#   REUSE_LOADTEST=1          do not start LOADTEST_CMD; reuse external load
#   LOADTEST_CMD              command to run in its own process group
#                             (default: scripts/loadtest-group.sh with env below)
#   USERS/RATE/DURATION/SHARDS/SHARD_CONCURRENCY/BASE_URL/WS_URL/GATEWAYS/
#   TOKENS_FILE               passed to the default loadtest command
#   OUT_DIR                   reports (test/loadtest/reports/fault-kafka-<ts>)
#
# Prerequisites:
#   1. Docker, jq and curl are installed.
#   2. `docker compose -p nonoka-im-kafka-ha -f deploy/compose/kafka-ha.yml up -d`
#      (or point KAFKA_ADMIN_CONTAINER/TARGET_CONTAINER at another 3-broker lab).
#   3. A Nonoka stack using that Kafka cluster is running with metrics on
#      8001/8002 or discoverable containers; otherwise set METRICS_URLS.
#   4. The loadtest binary/stack is ready, or REUSE_LOADTEST=1 with external load.
#
# Usage:
#   ./scripts/fault-kafka.sh
#   TARGET_SERVICE=kafka-ha-1 LOAD_SETTLE_SECONDS=30 ./scripts/fault-kafka.sh
#   REUSE_LOADTEST=1 REQUIRE_REBALANCE=1 ./scripts/fault-kafka.sh
#   METRICS_URLS='gw1=http://127.0.0.1:8001/metrics,gw2=http://127.0.0.1:8002/metrics' \
#     ./scripts/fault-kafka.sh
#   DRY_RUN=1 ./scripts/fault-kafka.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=lib/benchlib.sh
source "$ROOT/scripts/lib/benchlib.sh"

COMPOSE_FILE="${COMPOSE_FILE:-$ROOT/deploy/compose/kafka-ha.yml}"
COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-nonoka-im-kafka-ha}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka-ha-1:19092,kafka-ha-2:19092,kafka-ha-3:19092}"
TOPIC="${TOPIC:-im-messages}"
GROUP="${GROUP:-msgworker-group}"
TARGET_SERVICE="${TARGET_SERVICE:-kafka-ha-2}"
ADMIN_SERVICE="${ADMIN_SERVICE:-kafka-ha-3}"
KAFKA_ADMIN_CONTAINER="${KAFKA_ADMIN_CONTAINER:-}"
TARGET_CONTAINER="${TARGET_CONTAINER:-}"
KAFKA_CLI_PREFIX="${KAFKA_CLI_PREFIX:-__auto__}"

REQUIRE_HA_TOPIC="${REQUIRE_HA_TOPIC:-1}"
REQUIRE_BROKERS="${REQUIRE_BROKERS:-3}"
RECOVERY_TIMEOUT="${RECOVERY_TIMEOUT:-240}"
STABLE_SECONDS="${STABLE_SECONDS:-8}"
POLL_INTERVAL="${POLL_INTERVAL:-2}"
LOAD_READY_TIMEOUT="${LOAD_READY_TIMEOUT:-420}"
LOAD_SETTLE_SECONDS="${LOAD_SETTLE_SECONDS:-15}"
BROKER_DOWN_SECONDS="${BROKER_DOWN_SECONDS:-0}"
POST_RECOVERY_SETTLE="${POST_RECOVERY_SETTLE:-5}"
REQUIRE_REBALANCE="${REQUIRE_REBALANCE:-0}"
RESTART_BROKER="${RESTART_BROKER:-1}"
REQUIRE_METRICS="${REQUIRE_METRICS:-1}"
REUSE_LOADTEST="${REUSE_LOADTEST:-0}"

METRICS_URLS="${METRICS_URLS:-}"
METRICS_DISCOVER="${METRICS_DISCOVER:-1}"
BENCH_METRICS_URLS="$METRICS_URLS"
BENCH_METRICS_DISCOVER="$METRICS_DISCOVER"

USERS="${USERS:-1000}"
RATE="${RATE:-0.05}"
DURATION="${DURATION:-300s}"
SHARDS="${SHARDS:-8}"
SHARD_CONCURRENCY="${SHARD_CONCURRENCY:-8}"
BASE_URL="${BASE_URL:-http://127.0.0.1:18000}"
WS_URL="${WS_URL:-ws://127.0.0.1:18000/ws}"
GATEWAYS="${GATEWAYS:-}"
TOKENS_FILE="${TOKENS_FILE:-/tmp/nonoka-kafka-fault/tokens-$USERS.csv}"
LOADTEST_CMD="${LOADTEST_CMD:-$ROOT/scripts/loadtest-group.sh}"
OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/fault-kafka-$(date +%Y%m%d-%H%M%S)}"

DRY_RUN="${DRY_RUN:-0}"

export USERS RATE DURATION SHARDS SHARD_CONCURRENCY BASE_URL WS_URL GATEWAYS TOKENS_FILE
export KAFKA_GROUP="$GROUP"
export REQUIRE_LAG_ZERO="${REQUIRE_LAG_ZERO:-1}"

DOCKER_OK=0
KAFKA_PREFIX=()
LOADTEST_PID=""
LOADTEST_PGID=""
LOADTEST_STARTED=0
BROKER_KILLED=0
BROKER_RESTARTED=0
TARGET_RESTART_POLICY=""
PASS=1
FAILURES=()
GROUP_STATE_BEFORE="unknown"
GROUP_STATE_AFTER="unknown"
GROUP_ASSIGN_BEFORE=""
GROUP_ASSIGN_AFTER=""
GROUP_CURRENT_BEFORE=0
LAG_BEFORE=0
LAG_AFTER="unknown"
RECOVERY_SECONDS=0
REBALANCE_OBSERVED=0
TOPIC_HA_OK=0
TOPIC_PARTITIONS=0
TOPIC_RF=0
TOPIC_MIN_ISR=0
BROKER_COUNT=0
LOAD_ACTIVITY=0
METRIC_STARTED=0
METRIC_FINISHED=0

declare -A MP_BEFORE=()
declare -A MP_AFTER=()
declare -A MP_DELTA=()
declare -A MP_FOUND=()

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

num_or_zero() {
  if [[ -n "${1:-}" ]]; then
    printf '%s' "$1"
  else
    printf '0'
  fi
}

add_failure() {
  FAILURES+=("$1")
  PASS=0
  warn "gate failed: $1"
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

validate_env() {
  local item
  for item in REQUIRE_HA_TOPIC REQUIRE_BROKERS RECOVERY_TIMEOUT STABLE_SECONDS POLL_INTERVAL \
    LOAD_READY_TIMEOUT LOAD_SETTLE_SECONDS BROKER_DOWN_SECONDS POST_RECOVERY_SETTLE \
    REQUIRE_REBALANCE RESTART_BROKER REQUIRE_METRICS REUSE_LOADTEST DRY_RUN; do
    [[ "${!item}" =~ ^[0-9]+$ ]] || fail "$item must be an integer (got '${!item}')"
  done
  (( POLL_INTERVAL >= 1 )) || fail "POLL_INTERVAL must be >= 1"
  (( RECOVERY_TIMEOUT >= 1 )) || fail "RECOVERY_TIMEOUT must be >= 1"
  case "$REUSE_LOADTEST" in 0|1) ;; *) fail "REUSE_LOADTEST must be 0 or 1" ;; esac
  case "$REQUIRE_REBALANCE" in 0|1) ;; *) fail "REQUIRE_REBALANCE must be 0 or 1" ;; esac
  case "$RESTART_BROKER" in 0|1) ;; *) fail "RESTART_BROKER must be 0 or 1" ;; esac
  case "$REQUIRE_METRICS" in 0|1) ;; *) fail "REQUIRE_METRICS must be 0 or 1" ;; esac
  [[ -n "$TOPIC" ]] || fail "TOPIC must not be empty"
  [[ -n "$GROUP" ]] || fail "GROUP must not be empty"
  [[ -n "$KAFKA_BOOTSTRAP" ]] || fail "KAFKA_BOOTSTRAP must not be empty"
  [[ "$TARGET_SERVICE" != "$ADMIN_SERVICE" ]] || fail "TARGET_SERVICE and ADMIN_SERVICE must differ"
}

compose() {
  docker compose -p "$COMPOSE_PROJECT_NAME" -f "$COMPOSE_FILE" "$@"
}

ensure_tools() {
  command -v docker >/dev/null 2>&1 || fail "docker is required"
  command -v jq >/dev/null 2>&1 || fail "jq is required for the JSON/Markdown summary"
  bench_init_docker
  DOCKER_OK="$BENCH_DOCKER_OK"
  (( DOCKER_OK == 1 )) || fail "docker daemon is not reachable"
}

discover_container() {
  local role="$1"
  local explicit="" service="" pattern=""
  case "$role" in
    admin)
      explicit="$KAFKA_ADMIN_CONTAINER"
      service="$ADMIN_SERVICE"
      ;;
    target)
      explicit="$TARGET_CONTAINER"
      service="$TARGET_SERVICE"
      ;;
    *) fail "unknown container role '$role'" ;;
  esac

  if [[ -n "$explicit" ]]; then
    printf '%s\n' "$explicit"
    return 0
  fi

  if [[ -f "$COMPOSE_FILE" ]] && command -v docker >/dev/null 2>&1; then
    local id
    id="$(compose ps -q "$service" 2>/dev/null | head -n 1 || true)"
    if [[ -n "$id" ]]; then
      printf '%s\n' "$id"
      return 0
    fi
  fi

  pattern="${service//-/_}"
  docker ps --format '{{.ID}}\t{{.Names}}' 2>/dev/null |
    awk -v p="$pattern" 'index($2, p) > 0 { print $1; exit }'
}

resolve_kafka_prefix() {
  if [[ "$KAFKA_CLI_PREFIX" == "__auto__" ]]; then
    [[ -n "$KAFKA_ADMIN_CONTAINER" ]] || fail "no Kafka admin container; start kafka-ha.yml or set KAFKA_ADMIN_CONTAINER"
    KAFKA_PREFIX=(docker exec "$KAFKA_ADMIN_CONTAINER")
  elif [[ -n "$KAFKA_CLI_PREFIX" ]]; then
    read -r -a KAFKA_PREFIX <<< "$KAFKA_CLI_PREFIX"
  else
    KAFKA_PREFIX=()
  fi
}

kafka_tool() {
  local tool="$1"
  shift
  local candidate tmp last=""
  tmp="$(mktemp "${TMPDIR:-/tmp}/nonoka-kafka-tool.XXXXXX")"
  for candidate in "$tool" "$tool.sh" "/opt/kafka/bin/$tool" "/opt/kafka/bin/$tool.sh"; do
    if "${KAFKA_PREFIX[@]}" "$candidate" "$@" >"$tmp" 2>&1; then
      cat "$tmp"
      rm -f "$tmp"
      return 0
    fi
    last="$(cat "$tmp")"
  done
  rm -f "$tmp"
  if [[ -n "$last" ]]; then
    printf '%s\n' "$last" >&2
  fi
  return 1
}

kafka_group_describe() {
  kafka_tool kafka-consumer-groups \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --describe --group "$GROUP"
}

kafka_group_state() {
  kafka_tool kafka-consumer-groups \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --describe --group "$GROUP" --state |
    awk '
      /^GROUP[[:space:]]/ {
        for (i = 1; i <= NF; i++) if ($i == "STATE") col = i
        next
      }
      col > 0 && $col != "" { print $col; exit }
    '
}

group_current_total() {
  awk '
    /^GROUP[[:space:]]/ {
      for (i = 1; i <= NF; i++) if ($i == "CURRENT-OFFSET") col = i
      next
    }
    col > 0 && $col ~ /^[0-9]+$/ { total += $col }
    END { print total + 0 }
  '
}

group_lag_total() {
  awk '
    /^GROUP[[:space:]]/ {
      for (i = 1; i <= NF; i++) if ($i == "LAG") col = i
      next
    }
    col > 0 && $col ~ /^[0-9]+$/ { total += $col }
    END { print total + 0 }
  '
}

group_assignment() {
  awk '
    /^GROUP[[:space:]]/ {
      for (i = 1; i <= NF; i++) if ($i == "CONSUMER-ID") col = i
      next
    }
    col > 0 && $col != "" && $col != "-" {
      printf "%s-%s=%s\n", $2, $3, $col
    }
  ' | sort
}

require_topic_ha() {
  local out partitions rf min_isr broker_ids
  info "Checking topic $TOPIC (bootstrap $KAFKA_BOOTSTRAP)"
  if ! out="$(kafka_tool kafka-topics --bootstrap-server "$KAFKA_BOOTSTRAP" --describe --topic "$TOPIC")"; then
    fail "cannot describe topic '$TOPIC'; create it (kafka-ha-init) or set TOPIC"
  fi
  partitions="$(printf '%s\n' "$out" | awk '{ for (i = 1; i < NF; i++) if ($i == "PartitionCount:") { print $(i + 1); exit } }')"
  rf="$(printf '%s\n' "$out" | awk '{ for (i = 1; i < NF; i++) if ($i == "ReplicationFactor:") { print $(i + 1); exit } }')"
  min_isr="$(printf '%s\n' "$out" | grep -o 'min\.insync\.replicas=[0-9][0-9]*' | head -n 1 | cut -d= -f2 || true)"
  TOPIC_PARTITIONS="${partitions:-0}"
  TOPIC_RF="${rf:-0}"
  TOPIC_MIN_ISR="${min_isr:-0}"

  if (( TOPIC_RF >= 3 && TOPIC_MIN_ISR >= 2 )); then
    TOPIC_HA_OK=1
  else
    TOPIC_HA_OK=0
  fi
  if (( REQUIRE_HA_TOPIC == 1 )); then
    if (( TOPIC_RF < 3 )); then
      fail "topic $TOPIC has replication factor $TOPIC_RF; the drill requires 3"
    fi
    if (( TOPIC_MIN_ISR < 2 )); then
      fail "topic $TOPIC has min.insync.replicas $TOPIC_MIN_ISR; the drill requires >= 2"
    fi
  fi

  if (( REQUIRE_BROKERS > 0 )); then
    broker_ids=""
    if broker_ids="$(kafka_tool kafka-broker-api-versions --bootstrap-server "$KAFKA_BOOTSTRAP" 2>/dev/null)"; then
      BROKER_COUNT="$(printf '%s\n' "$broker_ids" | grep -o 'id: [0-9][0-9]*' | sort -u | wc -l | tr -d ' ')"
    else
      BROKER_COUNT=0
    fi
    if (( BROKER_COUNT < REQUIRE_BROKERS )); then
      fail "found $BROKER_COUNT broker(s); REQUIRE_BROKERS=$REQUIRE_BROKERS"
    fi
  fi
  info "Topic HA OK: partitions=$TOPIC_PARTITIONS rf=$TOPIC_RF min.insync.replicas=$TOPIC_MIN_ISR brokers=$BROKER_COUNT"
}

start_load() {
  if (( REUSE_LOADTEST == 1 )); then
    info "REUSE_LOADTEST=1: waiting for externally managed load"
    return 0
  fi
  mkdir -p "$OUT_DIR"
  local log="$OUT_DIR/loadtest.log"
  : > "$log"
  info "Starting load generator: $LOADTEST_CMD"
  if command -v setsid >/dev/null 2>&1; then
    setsid bash -c "$LOADTEST_CMD" >>"$log" 2>&1 &
    LOADTEST_PID=$!
    LOADTEST_PGID=$LOADTEST_PID
  else
    bash -c "$LOADTEST_CMD" >>"$log" 2>&1 &
    LOADTEST_PID=$!
    LOADTEST_PGID=""
  fi
  LOADTEST_STARTED=1
  sleep 1
  if ! kill -0 "$LOADTEST_PID" 2>/dev/null; then
    tail -n 40 "$log" >&2 || true
    fail "load generator exited immediately; inspect $log"
  fi
  info "Load generator pid=$LOADTEST_PID log=$log"
}

stop_load() {
  (( LOADTEST_STARTED == 1 )) || return 0
  [[ -n "$LOADTEST_PID" ]] || return 0
  if ! kill -0 "$LOADTEST_PID" 2>/dev/null; then
    return 0
  fi
  info "Stopping load generator pid=$LOADTEST_PID"
  if [[ -n "$LOADTEST_PGID" ]]; then
    kill -TERM -- "-$LOADTEST_PGID" 2>/dev/null || true
  else
    kill -TERM "$LOADTEST_PID" 2>/dev/null || true
  fi
  local i
  for (( i = 0; i < 10; i++ )); do
    kill -0 "$LOADTEST_PID" 2>/dev/null || return 0
    sleep 1
  done
  if [[ -n "$LOADTEST_PGID" ]]; then
    kill -KILL -- "-$LOADTEST_PGID" 2>/dev/null || true
  else
    kill -KILL "$LOADTEST_PID" 2>/dev/null || true
  fi
  wait "$LOADTEST_PID" 2>/dev/null || true
}

wait_load_activity() {
  local deadline baseline current lag state
  baseline=0
  if GROUP_CURRENT_BEFORE_OUT="$(kafka_group_describe 2>/dev/null)"; then
    baseline="$(printf '%s\n' "$GROUP_CURRENT_BEFORE_OUT" | group_current_total)"
  fi
  deadline=$((SECONDS + LOAD_READY_TIMEOUT))
  info "Waiting for consumer-group activity (baseline committed offsets=$baseline, timeout=${LOAD_READY_TIMEOUT}s)"
  while :; do
    if (( REUSE_LOADTEST == 0 )) && ! kill -0 "$LOADTEST_PID" 2>/dev/null; then
      tail -n 40 "$OUT_DIR/loadtest.log" >&2 || true
      fail "load generator exited before producing measurable traffic"
    fi
    if out="$(kafka_group_describe 2>/dev/null)"; then
      current="$(printf '%s\n' "$out" | group_current_total)"
      lag="$(printf '%s\n' "$out" | group_lag_total)"
      if (( current > baseline )) || (( lag > 0 )); then
        LOAD_ACTIVITY=1
        info "Load activity observed: committed=$current lag=$lag"
        if (( LOAD_SETTLE_SECONDS > 0 )); then
          info "Settling ${LOAD_SETTLE_SECONDS}s before the fault"
          sleep "$LOAD_SETTLE_SECONDS"
        fi
        return 0
      fi
    fi
    if (( SECONDS >= deadline )); then
      fail "no consumer-group activity after ${LOAD_READY_TIMEOUT}s; check the load generator and GROUP=$GROUP"
    fi
    sleep "$POLL_INTERVAL"
  done
}

capture_metrics() {
  local phase="$1"
  local dir="$OUT_DIR/metrics/$phase"
  if bench_capture_metrics "$dir"; then
    info "Metrics $phase: $BENCH_CAPTURE_OK/$BENCH_CAPTURE_TOTAL endpoint(s) captured"
    return 0
  fi
  warn "Metrics $phase: 0/$BENCH_CAPTURE_TOTAL endpoint(s) captured (see $dir/availability.log)"
  return 1
}

kill_broker() {
  local running
  TARGET_RESTART_POLICY="$(docker inspect -f '{{.HostConfig.RestartPolicy.Name}}' "$TARGET_CONTAINER" 2>/dev/null || echo no)"
  if [[ -n "$TARGET_RESTART_POLICY" && "$TARGET_RESTART_POLICY" != "no" ]]; then
    # A restart policy would bring the broker back before recovery finishes,
    # turning the drill into a no-op. Restore it after the explicit restart.
    info "Suspending Docker restart policy '$TARGET_RESTART_POLICY' for the drill"
    docker update --restart=no "$TARGET_CONTAINER" >/dev/null 2>&1 || warn "could not suspend restart policy"
  fi
  info "Killing Kafka broker container $TARGET_CONTAINER ($TARGET_SERVICE)"
  docker kill "$TARGET_CONTAINER" >/dev/null
  BROKER_KILLED=1
  sleep 2
  running="$(docker inspect -f '{{.State.Running}}' "$TARGET_CONTAINER" 2>/dev/null || echo missing)"
  if [[ "$running" != "false" && "$running" != "missing" ]]; then
    fail "container $TARGET_CONTAINER is still running (state=$running)"
  fi
  info "Broker is down (state=$running)"
}

restart_broker() {
  local i running
  (( BROKER_KILLED == 1 )) || return 0
  (( BROKER_RESTARTED == 1 )) && return 0
  info "Restarting broker container $TARGET_CONTAINER"
  if ! docker start "$TARGET_CONTAINER" >/dev/null 2>&1; then
    warn "docker start $TARGET_CONTAINER failed"
    return 1
  fi
  for (( i = 0; i < 30; i++ )); do
    running="$(docker inspect -f '{{.State.Running}}' "$TARGET_CONTAINER" 2>/dev/null || echo missing)"
    if [[ "$running" == "true" ]]; then
      BROKER_RESTARTED=1
      if [[ -n "$TARGET_RESTART_POLICY" && "$TARGET_RESTART_POLICY" != "no" ]]; then
        docker update --restart="$TARGET_RESTART_POLICY" "$TARGET_CONTAINER" >/dev/null 2>&1 ||
          warn "could not restore restart policy '$TARGET_RESTART_POLICY'"
      fi
      info "Broker container is running again"
      return 0
    fi
    sleep 2
  done
  warn "broker container did not report running within 60s"
  return 1
}

wait_group_recovered() {
  local deadline state out lag assignment last_state="unknown" stable_since=0
  deadline=$((SECONDS + RECOVERY_TIMEOUT))
  RECOVERY_SECONDS=0
  info "Waiting for group $GROUP to be Stable with lag 0 (timeout=${RECOVERY_TIMEOUT}s)"
  while :; do
    state=""
    if state="$(kafka_group_state 2>/dev/null)"; then
      state="$(printf '%s' "$state" | tr -d '[:space:]')"
    fi
    if [[ -z "$state" ]]; then
      stable_since=0
      if (( SECONDS >= deadline )); then
        break
      fi
      sleep "$POLL_INTERVAL"
      continue
    fi
    if [[ "$state" != "$last_state" ]]; then
      info "Consumer group state: $state"
      last_state="$state"
    fi
    if [[ "$state" != "Stable" ]]; then
      REBALANCE_OBSERVED=1
      stable_since=0
      if (( SECONDS >= deadline )); then
        break
      fi
      sleep "$POLL_INTERVAL"
      continue
    fi

    if ! out="$(kafka_group_describe 2>/dev/null)"; then
      stable_since=0
      if (( SECONDS >= deadline )); then
        break
      fi
      sleep "$POLL_INTERVAL"
      continue
    fi
    lag="$(printf '%s\n' "$out" | group_lag_total)"
    assignment="$(printf '%s\n' "$out" | group_assignment)"
    if [[ "$assignment" != "$GROUP_ASSIGN_BEFORE" ]]; then
      REBALANCE_OBSERVED=1
    fi
    if [[ -z "$assignment" ]]; then
      stable_since=0
    elif [[ "$lag" == "0" ]]; then
      if (( stable_since == 0 )); then
        stable_since=$SECONDS
      elif (( SECONDS - stable_since >= STABLE_SECONDS )); then
        GROUP_STATE_AFTER="$state"
        GROUP_ASSIGN_AFTER="$assignment"
        LAG_AFTER="$lag"
        RECOVERY_SECONDS=$((SECONDS - (deadline - RECOVERY_TIMEOUT)))
        info "Group recovered: state=$state lag=0 rebalance_observed=$REBALANCE_OBSERVED"
        return 0
      fi
    else
      stable_since=0
    fi

    if (( SECONDS >= deadline )); then
      break
    fi
    sleep "$POLL_INTERVAL"
  done

  GROUP_STATE_AFTER="$last_state"
  if [[ -z "$LAG_AFTER" || "$LAG_AFTER" == "unknown" ]]; then
    LAG_AFTER="unknown"
  fi
  RECOVERY_SECONDS=$RECOVERY_TIMEOUT
  warn "group did not recover within ${RECOVERY_TIMEOUT}s (state=$GROUP_STATE_AFTER lag=$LAG_AFTER)"
  return 1
}

metric_pair() {
  local family="$1"
  local before after
  if before="$(bench_sum_family_dir "$OUT_DIR/metrics/before" "$family")"; then
    MP_FOUND["$family"]=1
  else
    MP_FOUND["$family"]=0
    before=0
  fi
  if after="$(bench_sum_family_dir "$OUT_DIR/metrics/after" "$family")"; then
    MP_FOUND["$family"]=$((MP_FOUND["$family"] | 1))
  else
    after=0
  fi
  MP_BEFORE["$family"]="$before"
  MP_AFTER["$family"]="$after"
  MP_DELTA["$family"]="$(bench_delta "$before" "$after")"
}

metric_value() {
  local family="$1"
  local which="$2"
  case "$which" in
    before) printf '%s' "${MP_BEFORE[$family]:-0}" ;;
    after) printf '%s' "${MP_AFTER[$family]:-0}" ;;
    delta) printf '%s' "${MP_DELTA[$family]:-0}" ;;
    *) printf '0' ;;
  esac
}

metric_found() {
  [[ "${MP_FOUND[$1]:-0}" == "1" ]]
}

check_zero_delta() {
  local family="$1" label="$2" delta
  delta="$(metric_value "$family" delta)"
  if awk -v d="$delta" 'BEGIN { exit !(d != 0) }'; then
    add_failure "$label delta is $delta (want 0)"
  fi
}

check_positive_delta() {
  local family="$1" label="$2" delta
  delta="$(metric_value "$family" delta)"
  if ! metric_found "$family"; then
    add_failure "$label metric $family is missing"
    return
  fi
  if ! awk -v d="$delta" 'BEGIN { exit !(d > 0) }'; then
    add_failure "$label delta is $delta (want > 0)"
  fi
}

evaluate_gates() {
  local delta
  if [[ "$LAG_AFTER" != "0" ]]; then
    add_failure "consumer-group lag after recovery is $LAG_AFTER (want 0)"
  fi
  if [[ "$GROUP_STATE_AFTER" != "Stable" ]]; then
    add_failure "consumer group did not settle in Stable (state=$GROUP_STATE_AFTER)"
  fi
  if (( REQUIRE_REBALANCE == 1 )) && (( REBALANCE_OBSERVED == 0 )); then
    add_failure "no consumer-group rebalance was observed (REQUIRE_REBALANCE=1)"
  fi
  if (( BROKER_KILLED == 0 )); then
    add_failure "no broker was killed"
  fi
  if (( LOAD_ACTIVITY == 0 )); then
    add_failure "no load activity was observed before the fault"
  fi
  if (( REQUIRE_HA_TOPIC == 1 && TOPIC_HA_OK == 0 )); then
    add_failure "topic HA preflight did not pass"
  fi

  if (( REQUIRE_METRICS == 1 )); then
    if (( BENCH_CAPTURE_OK == 0 )); then
      add_failure "no /metrics endpoint was reachable"
      return
    fi
  fi
  if (( BENCH_CAPTURE_OK == 0 )); then
    warn "metrics unavailable; drop/DLQ gates cannot be evaluated"
    return
  fi

  metric_pair nonoka_gateway_messages_published_total
  metric_pair nonoka_gateway_messages_pushed_total
  metric_pair nonoka_gateway_push_dropped_total
  metric_pair nonoka_gateway_control_dropped_total
  metric_pair nonoka_gateway_receipt_dropped_total
  metric_pair nonoka_msgworker_messages_consumed_total
  metric_pair nonoka_msgworker_messages_processed_total
  metric_pair nonoka_msgworker_push_attempts_total
  metric_pair nonoka_msgworker_push_failed_total
  metric_pair nonoka_msgworker_push_dropped_total
  metric_pair nonoka_msgworker_kafka_dlq_total
  metric_pair nonoka_msgworker_kafka_dlq_parked_total
  metric_pair nonoka_msgworker_kafka_transient_retry_total
  metric_pair nonoka_msgworker_duplicate_receipt_repair_total

  # ACK path proxy: every accepted publish produces a gateway ACK; with
  # AUTO_ACK=1 the notify count is also the expected ACK ingress.
  check_positive_delta nonoka_gateway_messages_published_total "gateway publish/ACK"
  check_positive_delta nonoka_gateway_messages_pushed_total "gateway push"
  check_positive_delta nonoka_msgworker_messages_consumed_total "msgworker consumed"
  check_positive_delta nonoka_msgworker_messages_processed_total "msgworker processed"
  check_positive_delta nonoka_msgworker_push_attempts_total "msgworker push attempts"

  check_zero_delta nonoka_gateway_push_dropped_total "gateway push drop"
  check_zero_delta nonoka_gateway_control_dropped_total "gateway control drop"
  check_zero_delta nonoka_gateway_receipt_dropped_total "gateway receipt drop"
  check_zero_delta nonoka_msgworker_push_dropped_total "msgworker push drop"
  check_zero_delta nonoka_msgworker_kafka_dlq_total "msgworker DLQ"
  check_zero_delta nonoka_msgworker_kafka_dlq_parked_total "msgworker DLQ parked"

  delta="$(metric_value nonoka_msgworker_push_failed_total delta)"
  if awk -v d="$delta" 'BEGIN { exit !(d < 0) }'; then
    add_failure "msgworker push_failed_total counter moved backwards ($delta)"
  fi
  delta="$(metric_value nonoka_gateway_messages_pushed_total delta)"
  if awk -v d="$delta" 'BEGIN { exit !(d < 0) }'; then
    add_failure "gateway messages_pushed_total counter moved backwards ($delta)"
  fi
}

write_summary() {
  local status="pass"
  (( PASS == 1 )) || status="fail"
  local failures_json='[]'
  if (( ${#FAILURES[@]} > 0 )); then
    failures_json="$(printf '%s\n' "${FAILURES[@]}" | jq -R . | jq -s .)"
  fi

  local metrics_json group_json gates_json config_json
  metrics_json="$(jq -n \
    --argjson before_gateway_published "$(num_or_zero "$(metric_value nonoka_gateway_messages_published_total before)")" \
    --argjson after_gateway_published "$(num_or_zero "$(metric_value nonoka_gateway_messages_published_total after)")" \
    --argjson delta_gateway_published "$(num_or_zero "$(metric_value nonoka_gateway_messages_published_total delta)")" \
    --argjson before_gateway_pushed "$(num_or_zero "$(metric_value nonoka_gateway_messages_pushed_total before)")" \
    --argjson after_gateway_pushed "$(num_or_zero "$(metric_value nonoka_gateway_messages_pushed_total after)")" \
    --argjson delta_gateway_pushed "$(num_or_zero "$(metric_value nonoka_gateway_messages_pushed_total delta)")" \
    --argjson delta_gateway_push_dropped "$(num_or_zero "$(metric_value nonoka_gateway_push_dropped_total delta)")" \
    --argjson delta_gateway_control_dropped "$(num_or_zero "$(metric_value nonoka_gateway_control_dropped_total delta)")" \
    --argjson delta_gateway_receipt_dropped "$(num_or_zero "$(metric_value nonoka_gateway_receipt_dropped_total delta)")" \
    --argjson before_msgworker_processed "$(num_or_zero "$(metric_value nonoka_msgworker_messages_processed_total before)")" \
    --argjson after_msgworker_processed "$(num_or_zero "$(metric_value nonoka_msgworker_messages_processed_total after)")" \
    --argjson delta_msgworker_processed "$(num_or_zero "$(metric_value nonoka_msgworker_messages_processed_total delta)")" \
    --argjson delta_msgworker_consumed "$(num_or_zero "$(metric_value nonoka_msgworker_messages_consumed_total delta)")" \
    --argjson delta_msgworker_push_attempts "$(num_or_zero "$(metric_value nonoka_msgworker_push_attempts_total delta)")" \
    --argjson delta_msgworker_push_failed "$(num_or_zero "$(metric_value nonoka_msgworker_push_failed_total delta)")" \
    --argjson delta_msgworker_push_dropped "$(num_or_zero "$(metric_value nonoka_msgworker_push_dropped_total delta)")" \
    --argjson delta_msgworker_dlq "$(num_or_zero "$(metric_value nonoka_msgworker_kafka_dlq_total delta)")" \
    --argjson delta_msgworker_dlq_parked "$(num_or_zero "$(metric_value nonoka_msgworker_kafka_dlq_parked_total delta)")" \
    --argjson delta_msgworker_transient_retry "$(num_or_zero "$(metric_value nonoka_msgworker_kafka_transient_retry_total delta)")" \
    --argjson captured_endpoints "$(num_or_zero "$BENCH_CAPTURE_OK")" \
    --argjson total_endpoints "$(num_or_zero "$BENCH_CAPTURE_TOTAL")" \
    '{gateway:{published_ack:{before:$before_gateway_published,after:$after_gateway_published,delta:$delta_gateway_published},push:{before:$before_gateway_pushed,after:$after_gateway_pushed,delta:$delta_gateway_pushed},push_dropped:$delta_gateway_push_dropped,control_dropped:$delta_gateway_control_dropped,receipt_dropped:$delta_gateway_receipt_dropped},msgworker:{processed:{before:$before_msgworker_processed,after:$after_msgworker_processed,delta:$delta_msgworker_processed},consumed_delta:$delta_msgworker_consumed,push_attempts_delta:$delta_msgworker_push_attempts,push_failed_delta:$delta_msgworker_push_failed,push_dropped:$delta_msgworker_push_dropped,dlq:$delta_msgworker_dlq,dlq_parked:$delta_msgworker_dlq_parked,transient_retry:$delta_msgworker_transient_retry},capture:{endpoints_ok:$captured_endpoints,endpoints_total:$total_endpoints}}')"

  group_json="$(jq -n \
    --arg state_before "$GROUP_STATE_BEFORE" \
    --arg state_after "$GROUP_STATE_AFTER" \
    --argjson current_before "$(num_or_zero "$GROUP_CURRENT_BEFORE")" \
    --argjson lag_before "$(num_or_zero "$LAG_BEFORE")" \
    --argjson lag_after "$(num_or_zero "$( [[ "$LAG_AFTER" =~ ^[0-9]+$ ]] && echo "$LAG_AFTER" || echo -1 )")" \
    --argjson rebalance_observed "$(json_bool "$REBALANCE_OBSERVED")" \
    --argjson recovery_seconds "$(num_or_zero "$RECOVERY_SECONDS")" \
    '{state_before:$state_before,state_after:$state_after,committed_offsets_before:$current_before,lag_before:$lag_before,lag_after:$lag_after,rebalance_observed:$rebalance_observed,recovery_seconds:$recovery_seconds}')"

  gates_json="$(jq -n \
    --argjson topic_ha "$(json_bool "$TOPIC_HA_OK")" \
    --argjson broker_killed "$(json_bool "$BROKER_KILLED")" \
    --argjson load_activity "$(json_bool "$LOAD_ACTIVITY")" \
    --argjson lag_zero "$(json_bool "$( [[ "$LAG_AFTER" == "0" ]] && echo 1 || echo 0 )")" \
    --argjson group_stable "$(json_bool "$( [[ "$GROUP_STATE_AFTER" == "Stable" ]] && echo 1 || echo 0 )")" \
    --argjson rebalance_observed "$(json_bool "$REBALANCE_OBSERVED")" \
    --argjson broker_restarted "$(json_bool "$BROKER_RESTARTED")" \
    '{topic_ha:$topic_ha,broker_killed:$broker_killed,load_activity:$load_activity,lag_zero:$lag_zero,group_stable:$group_stable,rebalance_observed:$rebalance_observed,broker_restarted:$broker_restarted}')"

  config_json="$(jq -n \
    --arg bootstrap "$KAFKA_BOOTSTRAP" \
    --arg topic "$TOPIC" \
    --arg group "$GROUP" \
    --arg target_service "$TARGET_SERVICE" \
    --arg target_container "$TARGET_CONTAINER" \
    --arg admin_container "$KAFKA_ADMIN_CONTAINER" \
    --arg loadtest_cmd "$LOADTEST_CMD" \
    --argjson reuse_loadtest "$(json_bool "$REUSE_LOADTEST")" \
    --argjson topic_partitions "$(num_or_zero "$TOPIC_PARTITIONS")" \
    --argjson topic_replication_factor "$(num_or_zero "$TOPIC_RF")" \
    --argjson topic_min_insync_replicas "$(num_or_zero "$TOPIC_MIN_ISR")" \
    --argjson broker_count "$(num_or_zero "$BROKER_COUNT")" \
    --argjson recovery_timeout "$(num_or_zero "$RECOVERY_TIMEOUT")" \
    --argjson broker_down_seconds "$(num_or_zero "$BROKER_DOWN_SECONDS")" \
    '{bootstrap:$bootstrap,topic:$topic,group:$group,target_service:$target_service,target_container:$target_container,admin_container:$admin_container,loadtest_cmd:$loadtest_cmd,reuse_loadtest:$reuse_loadtest,topic_partitions:$topic_partitions,topic_replication_factor:$topic_replication_factor,topic_min_insync_replicas:$topic_min_insync_replicas,broker_count:$broker_count,recovery_timeout_sec:$recovery_timeout,broker_down_sec:$broker_down_seconds}')"

  jq -n \
    --arg scenario "kafka-broker-fault" \
    --arg status "$status" \
    --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --arg out_dir "$OUT_DIR" \
    --argjson config "$config_json" \
    --argjson group "$group_json" \
    --argjson metrics "$metrics_json" \
    --argjson gates "$gates_json" \
    --argjson failures "$failures_json" \
    '{scenario:$scenario,status:$status,generated_at:$generated_at,out_dir:$out_dir,config:$config,group:$group,metrics:$metrics,gates:$gates,failures:$failures}' \
    > "$OUT_DIR/summary.json"

  {
    echo "# Kafka broker fault drill"
    echo
    echo "- Status: **$status**"
    echo "- Generated: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "- Topic: \`$TOPIC\` (partitions=$TOPIC_PARTITIONS, RF=$TOPIC_RF, min.insync.replicas=$TOPIC_MIN_ISR)"
    echo "- Consumer group: \`$GROUP\`"
    echo "- Killed broker: \`$TARGET_SERVICE\` (\`$TARGET_CONTAINER\`)"
    echo "- Rebalance observed: $REBALANCE_OBSERVED; recovery: ${RECOVERY_SECONDS}s"
    echo "- Lag after recovery: $LAG_AFTER"
    echo
    echo "## Gates"
    echo
    echo "| Gate | Result |"
    echo "| --- | --- |"
    printf '| Topic RF=3 / min.insync.replicas>=2 | %s |\n' "$( (( TOPIC_HA_OK == 1 )) && echo PASS || echo FAIL )"
    printf '| Broker killed | %s |\n' "$( (( BROKER_KILLED == 1 )) && echo PASS || echo FAIL )"
    printf '| Load activity before fault | %s |\n' "$( (( LOAD_ACTIVITY == 1 )) && echo PASS || echo FAIL )"
    printf '| Group Stable and lag 0 | %s |\n' "$( [[ "$GROUP_STATE_AFTER" == "Stable" && "$LAG_AFTER" == "0" ]] && echo PASS || echo FAIL )"
    printf '| Rebalance observed | %s |\n' "$( (( REBALANCE_OBSERVED == 1 )) && echo PASS || echo WARN )"
    printf '| No gateway/msgworker drops or DLQ | %s |\n' "$( (( PASS == 1 )) && echo PASS || echo CHECK_FAILURES )"
    printf '| Broker restarted | %s |\n' "$( (( BROKER_RESTARTED == 1 )) && echo PASS || echo WARN )"
    echo
    echo "## Metric deltas (before -> after)"
    echo
    echo "| Metric | Before | After | Delta |"
    echo "| --- | ---: | ---: | ---: |"
    printf '| gateway published (ACK proxy) | %s | %s | %s |\n' \
      "$(metric_value nonoka_gateway_messages_published_total before)" \
      "$(metric_value nonoka_gateway_messages_published_total after)" \
      "$(metric_value nonoka_gateway_messages_published_total delta)"
    printf '| gateway pushed | %s | %s | %s |\n' \
      "$(metric_value nonoka_gateway_messages_pushed_total before)" \
      "$(metric_value nonoka_gateway_messages_pushed_total after)" \
      "$(metric_value nonoka_gateway_messages_pushed_total delta)"
    printf '| msgworker processed | %s | %s | %s |\n' \
      "$(metric_value nonoka_msgworker_messages_processed_total before)" \
      "$(metric_value nonoka_msgworker_messages_processed_total after)" \
      "$(metric_value nonoka_msgworker_messages_processed_total delta)"
    printf '| gateway push drop | - | - | %s |\n' "$(metric_value nonoka_gateway_push_dropped_total delta)"
    printf '| gateway control drop | - | - | %s |\n' "$(metric_value nonoka_gateway_control_dropped_total delta)"
    printf '| gateway receipt drop | - | - | %s |\n' "$(metric_value nonoka_gateway_receipt_dropped_total delta)"
    printf '| msgworker push drop | - | - | %s |\n' "$(metric_value nonoka_msgworker_push_dropped_total delta)"
    printf '| msgworker DLQ | - | - | %s |\n' "$(metric_value nonoka_msgworker_kafka_dlq_total delta)"
    echo
    if (( ${#FAILURES[@]} > 0 )); then
      echo "## Failures"
      echo
      local failure
      for failure in "${FAILURES[@]}"; do
        echo "- $failure"
      done
      echo
    fi
    echo "Metrics snapshots: \`$OUT_DIR/metrics/before\` and \`$OUT_DIR/metrics/after\`."
  } > "$OUT_DIR/summary.md"

  info "Summary JSON: $OUT_DIR/summary.json"
  info "Summary Markdown: $OUT_DIR/summary.md"
}

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  stop_load
  if (( BROKER_KILLED == 1 && BROKER_RESTARTED == 0 && RESTART_BROKER == 1 )); then
    restart_broker >/dev/null 2>&1 || true
  fi
  exit "$rc"
}

trap cleanup EXIT INT TERM

main() {
  parse_args "$@"
  validate_env

  if (( DRY_RUN == 1 )); then
    cat <<EOF
Kafka fault drill (dry run)
  compose:        $COMPOSE_FILE ($COMPOSE_PROJECT_NAME)
  bootstrap:      $KAFKA_BOOTSTRAP
  topic/group:    $TOPIC / $GROUP
  kill:           $TARGET_SERVICE (${TARGET_CONTAINER:-auto-discovered})
  admin:          $ADMIN_SERVICE (${KAFKA_ADMIN_CONTAINER:-auto-discovered})
  recovery:       ${RECOVERY_TIMEOUT}s, stable ${STABLE_SECONDS}s, poll ${POLL_INTERVAL}s
  loadtest:       reuse=$REUSE_LOADTEST cmd=$LOADTEST_CMD
  load env:       USERS=$USERS RATE=$RATE DURATION=$DURATION SHARDS=$SHARDS BASE_URL=$BASE_URL
  metrics:        ${METRICS_URLS:-auto-discover}
  output:         $OUT_DIR
EOF
    exit 0
  fi

  ensure_tools
  command -v curl >/dev/null 2>&1 || fail "curl is required for /metrics snapshots"

  if [[ "$KAFKA_CLI_PREFIX" == "__auto__" ]]; then
    info "Resolving Kafka admin container"
    KAFKA_ADMIN_CONTAINER="$(discover_container admin)"
    [[ -n "$KAFKA_ADMIN_CONTAINER" ]] || fail "no admin container found; start kafka-ha.yml or set KAFKA_ADMIN_CONTAINER"
    info "Kafka admin container: $KAFKA_ADMIN_CONTAINER"
  else
    info "Using explicit Kafka CLI prefix: ${KAFKA_CLI_PREFIX:-<host PATH>}"
  fi

  info "Resolving target broker container"
  TARGET_CONTAINER="$(discover_container target)"
  [[ -n "$TARGET_CONTAINER" ]] || fail "no target container found; start kafka-ha.yml or set TARGET_CONTAINER"
  [[ "$TARGET_CONTAINER" != "$KAFKA_ADMIN_CONTAINER" ]] || fail "target and admin containers must differ"
  info "Target broker container: $TARGET_CONTAINER"

  resolve_kafka_prefix
  export KAFKA_CONTAINER="$KAFKA_ADMIN_CONTAINER"
  export KAFKA_BOOTSTRAP
  mkdir -p "$OUT_DIR"

  require_topic_ha

  if GROUP_CURRENT_BEFORE_OUT="$(kafka_group_describe 2>/dev/null)"; then
    GROUP_CURRENT_BEFORE="$(printf '%s\n' "$GROUP_CURRENT_BEFORE_OUT" | group_current_total)"
    LAG_BEFORE="$(printf '%s\n' "$GROUP_CURRENT_BEFORE_OUT" | group_lag_total)"
    GROUP_ASSIGN_BEFORE="$(printf '%s\n' "$GROUP_CURRENT_BEFORE_OUT" | group_assignment)"
  fi
  GROUP_STATE_BEFORE="$(kafka_group_state 2>/dev/null || true)"
  info "Group baseline: state=${GROUP_STATE_BEFORE:-unknown} committed=$GROUP_CURRENT_BEFORE lag=$LAG_BEFORE"

  start_load
  wait_load_activity

  if ! capture_metrics before; then
    if (( REQUIRE_METRICS == 1 )); then
      fail "no /metrics endpoints; set METRICS_URLS or REQUIRE_METRICS=0"
    fi
    add_failure "metrics unavailable before the fault"
  fi

  # Re-read the baseline immediately before the fault so the assignment
  # comparison captures the group state that the kill actually changes.
  if GROUP_CURRENT_BEFORE_OUT="$(kafka_group_describe 2>/dev/null)"; then
    GROUP_CURRENT_BEFORE="$(printf '%s\n' "$GROUP_CURRENT_BEFORE_OUT" | group_current_total)"
    LAG_BEFORE="$(printf '%s\n' "$GROUP_CURRENT_BEFORE_OUT" | group_lag_total)"
    GROUP_ASSIGN_BEFORE="$(printf '%s\n' "$GROUP_CURRENT_BEFORE_OUT" | group_assignment)"
    GROUP_STATE_BEFORE="$(kafka_group_state 2>/dev/null || echo unknown)"
  fi
  info "Pre-fault group: state=$GROUP_STATE_BEFORE committed=$GROUP_CURRENT_BEFORE lag=$LAG_BEFORE"

  kill_broker
  if (( BROKER_DOWN_SECONDS > 0 )); then
    info "Holding the broker down for ${BROKER_DOWN_SECONDS}s"
    sleep "$BROKER_DOWN_SECONDS"
  fi

  if ! wait_group_recovered; then
    add_failure "consumer group did not recover within ${RECOVERY_TIMEOUT}s"
  fi
  if (( POST_RECOVERY_SETTLE > 0 )); then
    sleep "$POST_RECOVERY_SETTLE"
  fi

  if ! capture_metrics after; then
    add_failure "metrics unavailable after recovery"
  fi

  evaluate_gates

  if (( RESTART_BROKER == 1 )); then
    if ! restart_broker; then
      add_failure "failed to restart killed broker $TARGET_CONTAINER"
    fi
  else
    warn "RESTART_BROKER=0: $TARGET_CONTAINER is left down"
  fi

  write_summary
  if (( PASS == 0 )); then
    exit 1
  fi
  info "Fault drill passed"
}

main "$@"
