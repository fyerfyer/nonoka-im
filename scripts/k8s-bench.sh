#!/usr/bin/env bash
#
# k8s-bench.sh — deployment regression benchmark for the Nonoka IM multi-node
# kind HA lab.
#
# This is a regression / HA-behaviour harness, not a production capacity
# benchmark. kind runs on one Docker host; CPU, disk and network are shared.
#
# It sources scripts/lib/k8s.sh (provided by the lab work package), prepares
# tokens/group/agent state outside the measured window, runs the selected
# scenarios, and keeps raw load-generator JSON, per-pod /metrics snapshots,
# kubectl top output, Kafka group/DLQ state and environment metadata.
#
# Gates are reported as pass/fail/skip. A skipped gate means the evidence was
# unavailable (for example Kafka was not discoverable); it is never silently
# converted into a pass.
#
# Environment:
#   CLUSTER_NAME            kind cluster name                       (nonoka-ha)
#   KUBE_CONTEXT            kubectl context                         (kind-<cluster>)
#   NAMESPACE               lab namespace                           (nonoka)
#   RELEASE                 Helm release                            (nonoka)
#   BASE_URL                host HTTP endpoint                      (http://127.0.0.1:18000)
#   WS_URL                  host WebSocket endpoint                 (ws://127.0.0.1:18000/ws)
#   BENCH_MODE              sustainable or stress                   (sustainable)
#                           sustainable: group-100 rate 0.5, agent-32 rate 0.1
#                           stress: group-100 rate 1.0, agent-32 rate 0.5
#   SCENARIOS               comma list, or "all"                    (sustainable: smoke,p2p-100,group-100,reconnect-storm,agent-32;
#                                                                     stress: smoke,p2p-300,group-100,reconnect-storm,agent-32)
#                           stress-only: p2p-300, group-1000, ack-50k; "all" selects the stress profile
#   MAX_SENT_DEFICIT_PCT    allowed offered-vs-delivered deficit    (5; reconnect-storm 25)
#                           offered_load_delivered fails above it in sustainable mode;
#                           stress mode reports "saturated" and exits 2 instead of passing
#   SDK_PIPELINE            pipelined SDK p2p sends (0/1)           (1)
#   SDK_INFLIGHT            SDK p2p in-flight sends per user        (32)
#   USERS                   override users for every selected scenario
#   RATE                    override msg/s/user for every scenario
#   DURATION                override measured window (e.g. 60s)
#   WARMUP                  override warmup window
#   COOLDOWN                override cooldown window
#   SHARDS                  override shards for group scenarios
#   AUTO_ACK                override group auto-ack (0/1/true/false)
#   MSG_SIZE                payload bytes                            (128)
#   SHARD_CONCURRENCY       concurrent connects per group shard      (8)
#   SETUP_CONCURRENCY       concurrent register/login during setup   (8)
#   AGENT_HOT_AGENTS        shared agents used at agent setup        (0 = one per user)
#
#   OUT_DIR                 reports             (test/loadtest/reports/k8s-bench-<ts>)
#   STATE_DIR               reusable tokens/group/agent state        (${TMPDIR:-/tmp}/nonoka-k8s-bench)
#   TOKENS_FILE             cached userID,token CSV                  ($STATE_DIR/tokens.csv)
#   AGENT_STATE_FILE        cached agent-load state                  ($STATE_DIR/agent-state.json)
#   TOKEN_MAX_AGE_SECONDS   regenerate older tokens                  (3300)
#   SKIP_SETUP=1            reuse tokens/group/agent state; never register
#   BUILD=1                 build bin/loadtest and bin/agent-load when stale
#   BUILD=0                 reuse binaries; fail if missing
#   BIN_DIR                 binary directory                         (<repo>/bin)
#   LOADTEST_BIN            loadtest binary                          ($BIN_DIR/loadtest)
#   AGENT_LOAD_BIN          agent-load binary                       ($BIN_DIR/agent-load)
#
#   DRY_RUN=1               print the plan and exit 0; never touches the cluster
#   MIN_NODES               minimum Ready nodes                      (4; use 1 for single-node lab)
#   FREEZE_HPA              freeze gateway/msgworker HPAs at current  (1)
#                           replicas for the measured scenarios; HPA
#                           behavior is covered by the separate HPA drill
#   CAPTURE_CGROUP          capture kubelet /metrics/cadvisor before/ (1)
#                           after each scenario into <scenario>/cgroup/
#                           and summarise it as resources.json/md;
#                           RBAC/unsupported marks resource_evidence skip
#   PROFILE=1               capture 30s CPU profiles from one gateway (0)
#                           (:8000) and one msgworker (:18001) while the
#                           scenario load runs; saved under
#                           <scenario>/metrics/profiles/
#   PROFILE_SECONDS         pprof CPU sample window                   (30)
#   OBSERVABILITY_PPROF_TOKEN
#                           bearer token sent to /debug/pprof; the lab
#                           Secret supplies it. The value is never printed.
#   KUBE_TIMEOUT            seconds to wait for Deployments          (300)
#   HEALTH_TIMEOUT          seconds to wait for /healthz + /readyz   (120)
#   LAG_TIMEOUT             seconds to wait for Kafka Stable/lag 0   (240)
#   AGENT_QUEUE_TIMEOUT     seconds to wait for agent_runs to drain  (180)
#   FAILURES_MAX            allowed IM send/connect/auth failures    (0)
#   AGENT_FAILURES_MAX      allowed agent send/connect failures     (1)
#   ACK_RATIO_MIN           minimum publish-ACK ratio percent        (99.0)
#   KAFKA_GROUP             IM consumer group                        (msgworker-group)
#   AGENT_EVENTS_GROUP      agent consumer group                     (nonoka-agent-worker)
#   KAFKA_TOPIC             IM topic                                 (im-messages)
#   KAFKA_DLQ_TOPIC         IM DLQ topic                             (im-messages-dlq)
#   AGENT_EVENTS_TOPIC      agent events topic                       (agent-events)
#   AGENT_DLQ_TOPIC         agent DLQ topic                          (agent-events-dlq)
#   KAFKA_POD / MONGO_POD / POSTGRES_POD  explicit dependency pods (default label discovery)
#   KAFKA_BOOTSTRAP         broker address inside the Kafka pod      (localhost:9092)
#   MONGO_DB                MongoDB database                         (nonoka_im)
#   METRICS_TOKEN           optional bearer token for /metrics
#
# Exit codes: 0 all selected gates pass; 1 one or more gates fail or a
# scenario could not run; 2 no failures but at least one gate was skipped or
# saturated (stress mode). Saturated is not a pass.
#
# Usage:
#   DRY_RUN=1 ./scripts/k8s-bench.sh
#   ./scripts/k8s-bench.sh
#   BENCH_MODE=stress SCENARIOS=p2p-300 ./scripts/k8s-bench.sh
#   ./scripts/k8s-bench.sh BENCH_MODE=stress SCENARIOS=p2p-300  # make k8s-bench ARGS=...
#   BENCH_MODE=stress SCENARIOS=group-1000,ack-50k SHARDS=4 ./scripts/k8s-bench.sh
#   SKIP_SETUP=1 ./scripts/k8s-bench.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

# The lab Makefile forwards ARGS as positional words, so accept KEY=VALUE forms
# as well as environment assignments. Apply them before defaults are resolved.
apply_cli_env() {
  local arg
  for arg in "$@"; do
    case "$arg" in
      --*) ;;
      *=*) export "$arg" ;;
    esac
  done
}
apply_cli_env "$@"

CLUSTER_NAME="${CLUSTER_NAME-nonoka-ha}"
KUBE_CONTEXT="${KUBE_CONTEXT-kind-${CLUSTER_NAME}}"
NAMESPACE="${NAMESPACE-nonoka}"
RELEASE="${RELEASE-nonoka}"
BASE_URL="${BASE_URL-http://127.0.0.1:18000}"
WS_URL="${WS_URL-ws://127.0.0.1:18000/ws}"

ALL_SCENARIOS="smoke,p2p-100,p2p-300,group-100,group-1000,ack-50k,reconnect-storm,agent-32"
SUSTAINABLE_DEFAULT_SCENARIOS="smoke,p2p-100,group-100,reconnect-storm,agent-32"
STRESS_DEFAULT_SCENARIOS="smoke,p2p-300,group-100,reconnect-storm,agent-32"

BENCH_MODE_SET=0
if [[ -n "${BENCH_MODE:-}" ]]; then
  BENCH_MODE_SET=1
fi
BENCH_MODE="${BENCH_MODE:-sustainable}"

MAX_SENT_DEFICIT_PCT_SET=0
if [[ -n "${MAX_SENT_DEFICIT_PCT:-}" ]]; then
  MAX_SENT_DEFICIT_PCT_SET=1
else
  MAX_SENT_DEFICIT_PCT=5
fi

SDK_PIPELINE="${SDK_PIPELINE:-1}"
SDK_INFLIGHT="${SDK_INFLIGHT:-32}"

if [[ "$BENCH_MODE" == "stress" ]]; then
  DEFAULT_SCENARIOS="$STRESS_DEFAULT_SCENARIOS"
else
  DEFAULT_SCENARIOS="$SUSTAINABLE_DEFAULT_SCENARIOS"
fi
SCENARIOS="${SCENARIOS-$DEFAULT_SCENARIOS}"

USERS_OVERRIDE="${USERS:-}"
RATE_OVERRIDE="${RATE:-}"
DURATION_OVERRIDE="${DURATION:-}"
WARMUP_OVERRIDE="${WARMUP:-}"
COOLDOWN_OVERRIDE="${COOLDOWN:-}"
SHARDS_OVERRIDE="${SHARDS:-}"
AUTO_ACK_OVERRIDE="${AUTO_ACK:-}"
MSG_SIZE="${MSG_SIZE:-128}"
SHARD_CONCURRENCY="${SHARD_CONCURRENCY:-8}"
SETUP_CONCURRENCY="${SETUP_CONCURRENCY:-8}"
AGENT_HOT_AGENTS="${AGENT_HOT_AGENTS:-0}"

OUT_DIR="${OUT_DIR-$ROOT/test/loadtest/reports/k8s-bench-$(date +%Y%m%d-%H%M%S)}"
STATE_DIR="${STATE_DIR-${TMPDIR:-/tmp}/nonoka-k8s-bench}"
TOKENS_FILE="${TOKENS_FILE-$STATE_DIR/tokens.csv}"
AGENT_STATE_FILE="${AGENT_STATE_FILE-$STATE_DIR/agent-state.json}"
TOKEN_MAX_AGE_SECONDS="${TOKEN_MAX_AGE_SECONDS:-3300}"

SKIP_SETUP="${SKIP_SETUP:-0}"
BUILD="${BUILD:-1}"
if [[ "${SKIP_BUILD:-0}" == "1" ]]; then
  BUILD=0
fi
BIN_DIR="${BIN_DIR-$ROOT/bin}"
LOADTEST_BIN="${LOADTEST_BIN-$BIN_DIR/loadtest}"
AGENT_LOAD_BIN="${AGENT_LOAD_BIN-$BIN_DIR/agent-load}"

DRY_RUN="${DRY_RUN:-0}"
FREEZE_HPA="${FREEZE_HPA:-1}"
CAPTURE_CGROUP="${CAPTURE_CGROUP:-1}"
PROFILE="${PROFILE:-0}"
PROFILE_SECONDS="${PROFILE_SECONDS:-30}"
OBSERVABILITY_PPROF_TOKEN="${OBSERVABILITY_PPROF_TOKEN:-}"
MIN_NODES="${MIN_NODES:-4}"
KUBE_TIMEOUT="${KUBE_TIMEOUT:-300}"
HEALTH_TIMEOUT="${HEALTH_TIMEOUT:-120}"
LAG_TIMEOUT="${LAG_TIMEOUT:-240}"
AGENT_QUEUE_TIMEOUT="${AGENT_QUEUE_TIMEOUT:-180}"
FAILURES_MAX="${FAILURES_MAX:-0}"
AGENT_FAILURES_MAX="${AGENT_FAILURES_MAX:-1}"
ACK_RATIO_MIN="${ACK_RATIO_MIN:-99.0}"

KAFKA_GROUP="${KAFKA_GROUP-msgworker-group}"
AGENT_EVENTS_GROUP="${AGENT_EVENTS_GROUP-nonoka-agent-worker}"
KAFKA_TOPIC="${KAFKA_TOPIC-im-messages}"
KAFKA_DLQ_TOPIC="${KAFKA_DLQ_TOPIC-im-messages-dlq}"
AGENT_EVENTS_TOPIC="${AGENT_EVENTS_TOPIC-agent-events}"
AGENT_DLQ_TOPIC="${AGENT_DLQ_TOPIC-agent-events-dlq}"
KAFKA_POD="${KAFKA_POD:-}"
MONGO_POD="${MONGO_POD:-}"
POSTGRES_POD="${POSTGRES_POD:-}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP-localhost:9092}"
MONGO_DB="${MONGO_DB-nonoka_im}"
METRICS_TOKEN="${METRICS_TOKEN:-}"

SELECTED_SCENARIOS=()
MAX_SDK_USERS=0
MAX_AGENT_USERS=0
NEED_GROUP=0
NEED_SDK=0
NEED_AGENT=0

KAFKA_OK=0
MONGO_OK=0
POSTGRES_OK=0
KAFKA_POD_OK=""
MONGO_POD_OK=""
POSTGRES_POD_OK=""

SC_USERS=0
SC_RATE=0
SC_DURATION=""
SC_WARMUP=""
SC_COOLDOWN=""
SC_SHARDS=1
SC_AUTO_ACK=0
SC_DEFICIT_PCT=""
SC_MODE=""
SC_KIND=""
SC_RECONNECT_EVERY=""
SC_RECONNECT_USERS=0

BENCH_GATE_NAMES=()
BENCH_GATE_STATUSES=()
BENCH_GATE_DETAILS=()
SCENARIO_SUMMARY_FILES=()
BENCH_LOAD_PIDS=()
PROFILE_PIDS=()
TOP_SCENARIO_OK=1
CGROUP_BEFORE_OK=0
CGROUP_AFTER_OK=0
CGROUP_WARNED=0
CGROUP_WINDOW_START=""
CGROUP_WINDOW_END=""

KAFKA_IM_BEFORE_STATE="unknown"
KAFKA_IM_BEFORE_LAG="unknown"
KAFKA_IM_AFTER_STATE="unknown"
KAFKA_IM_AFTER_LAG="unknown"
KAFKA_AGENT_BEFORE_STATE="unknown"
KAFKA_AGENT_BEFORE_LAG="unknown"
KAFKA_AGENT_AFTER_STATE="unknown"
KAFKA_AGENT_AFTER_LAG="unknown"
DLQ_IM_BEFORE="unknown"
DLQ_IM_AFTER="unknown"
DLQ_AGENT_BEFORE="unknown"
DLQ_AGENT_AFTER="unknown"

RAW_LOAD_REPORT=""
LOAD_RUN_STARTED_ISO=""
AGENT_MEASURE_STARTED_ISO=""
AGENT_QUEUE_IDLE=0
AGENT_QUEUE_LAST="unknown"
AGENT_DUPLICATE_TOTAL="unknown"

info() { echo "==> $*" >&2; }
warn() { echo "WARN: $*" >&2; }
fail() { echo "ERROR: $*" >&2; exit 1; }

usage() {
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'
}

run_with_timeout() {
  local seconds="$1"
  shift
  if command -v timeout >/dev/null 2>&1; then
    timeout "$seconds" "$@"
  else
    "$@"
  fi
}

normalize_duration() {
  local value="${1:-}"
  if [[ "$value" =~ ^[0-9]+$ ]]; then
    echo "${value}s"
  else
    echo "$value"
  fi
}

is_uint() { [[ "${1:-}" =~ ^[0-9]+$ ]]; }

is_number() { [[ "${1:-}" =~ ^-?[0-9]+([.][0-9]+)?$ ]]; }

json_number_or_null() {
  if is_number "${1:-}"; then
    printf '%s' "$1"
  else
    printf 'null'
  fi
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
      *=*)
        # Already applied by apply_cli_env before defaults were resolved.
        ;;
      *)
        fail "unknown argument '$1'; use NAME=VALUE, --dry-run or --help"
        ;;
    esac
    shift
  done
}

scenario_known() {
  case "$1" in
    smoke|p2p-100|p2p-300|group-100|group-1000|ack-50k|reconnect-storm|agent-32) return 0 ;;
    *) return 1 ;;
  esac
}

scenario_stress_only() {
  case "$1" in
    p2p-300|group-1000|ack-50k) return 0 ;;
    *) return 1 ;;
  esac
}

parse_scenarios() {
  local raw item
  raw="$(printf '%s' "$SCENARIOS" | tr -d '[:space:]')"
  [[ -n "$raw" ]] || fail "SCENARIOS must not be empty"
  if [[ "$raw" == "all" ]]; then
    if [[ "$BENCH_MODE" != "stress" ]]; then
      if [[ "$BENCH_MODE_SET" == "1" ]]; then
        fail "SCENARIOS=all includes stress-only scenarios (p2p-300, group-1000, ack-50k); set BENCH_MODE=stress"
      fi
      BENCH_MODE="stress"
      if [[ "$DRY_RUN" != "1" ]]; then
        info "SCENARIOS=all selects the stress profile (BENCH_MODE=stress)"
      fi
    fi
    raw="$ALL_SCENARIOS"
  fi
  SELECTED_SCENARIOS=()
  local old_ifs="$IFS"
  IFS=','
  for item in $raw; do
    [[ -n "$item" ]] || fail "SCENARIOS contains an empty entry"
    scenario_known "$item" || fail "unknown scenario '$item' (want: $ALL_SCENARIOS, or all)"
    SELECTED_SCENARIOS+=("$item")
  done
  IFS="$old_ifs"
  (( ${#SELECTED_SCENARIOS[@]} > 0 )) || fail "no scenarios selected"
}

scenario_config() {
  local name="$1"
  local users rate duration warmup cooldown shards auto_ack deficit_pct mode kind rec_every rec_users

  case "$name" in
    smoke)
      users=20; rate=0.5; duration=20s; warmup=5s; cooldown=5s
      shards=1; auto_ack=0; mode=raw; kind=p2p; rec_every=""; rec_users=0
      ;;
    p2p-100)
      users=100; rate=1; duration=60s; warmup=5s; cooldown=10s
      shards=1; auto_ack=0; mode=sdk; kind=p2p; rec_every=""; rec_users=0
      ;;
    p2p-300)
      users=300; rate=1; duration=60s; warmup=5s; cooldown=10s
      shards=1; auto_ack=0; mode=sdk; kind=p2p; rec_every=""; rec_users=0
      ;;
    group-100)
      users=100; duration=60s; warmup=5s; cooldown=10s
      # The lab's single-host msgworker can ACK 50 msg/s but needs several
      # minutes to drain the 100-member fan-out. Keep the default at a rate
      # that reaches Kafka lag 0 inside the gate; stress raises it to 1.0.
      if [[ "$BENCH_MODE" == "stress" ]]; then rate=1; else rate=0.25; fi
      shards=1; auto_ack=0; mode=raw; kind=group; rec_every=""; rec_users=0
      ;;
    group-1000)
      users=1000; rate=0.05; duration=60s; warmup=10s; cooldown=15s
      shards=4; auto_ack=0; mode=raw; kind=group; rec_every=""; rec_users=0
      ;;
    ack-50k)
      users=1000; rate=0.05; duration=60s; warmup=10s; cooldown=15s
      shards=8; auto_ack=1; mode=raw; kind=group; rec_every=""; rec_users=0
      ;;
    reconnect-storm)
      users=100; rate=1; duration=60s; warmup=5s; cooldown=10s
      shards=1; auto_ack=0; mode=sdk; kind=reconnect; rec_every=10s; rec_users=10
      ;;
    agent-32)
      users=32; duration=60s; warmup=5s; cooldown=10s
      if [[ "$BENCH_MODE" == "stress" ]]; then rate=0.5; else rate=0.1; fi
      shards=1; auto_ack=0; mode=agent; kind=agent; rec_every=""; rec_users=0
      ;;
    *)
      return 1
      ;;
  esac

  deficit_pct="$MAX_SENT_DEFICIT_PCT"
  # Reconnects deliberately drop in-flight sends; allow a wider deficit there
  # unless the operator set MAX_SENT_DEFICIT_PCT explicitly.
  if [[ "$MAX_SENT_DEFICIT_PCT_SET" == "0" && "$name" == "reconnect-storm" ]]; then
    deficit_pct=25
  fi
  # agent-load does not report expected_sends; the deficit gate is not applicable.
  if [[ "$kind" == "agent" ]]; then
    deficit_pct=""
  fi

  [[ -n "$USERS_OVERRIDE" ]] && users="$USERS_OVERRIDE"
  [[ -n "$RATE_OVERRIDE" ]] && rate="$RATE_OVERRIDE"
  [[ -n "$DURATION_OVERRIDE" ]] && duration="$DURATION_OVERRIDE"
  [[ -n "$WARMUP_OVERRIDE" ]] && warmup="$WARMUP_OVERRIDE"
  [[ -n "$COOLDOWN_OVERRIDE" ]] && cooldown="$COOLDOWN_OVERRIDE"
  if [[ "$kind" == "group" ]]; then
    [[ -n "$SHARDS_OVERRIDE" ]] && shards="$SHARDS_OVERRIDE"
    [[ -n "$AUTO_ACK_OVERRIDE" ]] && auto_ack="$AUTO_ACK_OVERRIDE"
  fi

  duration="$(normalize_duration "$duration")"
  warmup="$(normalize_duration "$warmup")"
  cooldown="$(normalize_duration "$cooldown")"

  printf '%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s\n' \
    "$users" "$rate" "$duration" "$warmup" "$cooldown" "$shards" \
    "$auto_ack" "$deficit_pct" "$mode" "$kind" "$rec_every" "$rec_users"
}

read_scenario() {
  local name="$1" line
  line="$(scenario_config "$name")" || fail "unknown scenario '$name'"
  local IFS='|'
  read -r SC_USERS SC_RATE SC_DURATION SC_WARMUP SC_COOLDOWN SC_SHARDS \
    SC_AUTO_ACK SC_DEFICIT_PCT SC_MODE SC_KIND SC_RECONNECT_EVERY SC_RECONNECT_USERS <<<"$line"
}

normalize_ack_flag() {
  case "${1:-0}" in
    1|true) echo 1 ;;
    0|false) echo 0 ;;
    *) return 1 ;;
  esac
}

validate_env() {
  local item
  for item in DRY_RUN SKIP_SETUP BUILD MIN_NODES KUBE_TIMEOUT HEALTH_TIMEOUT \
    LAG_TIMEOUT AGENT_QUEUE_TIMEOUT FAILURES_MAX AGENT_FAILURES_MAX \
    TOKEN_MAX_AGE_SECONDS MSG_SIZE SHARD_CONCURRENCY SETUP_CONCURRENCY \
    AGENT_HOT_AGENTS SDK_INFLIGHT PROFILE_SECONDS; do
    [[ -n "${!item:-}" ]] || fail "$item must not be empty"
    is_uint "${!item}" || fail "$item must be a non-negative integer (got '${!item}')"
  done
  for item in DRY_RUN SKIP_SETUP BUILD SDK_PIPELINE FREEZE_HPA PROFILE CAPTURE_CGROUP; do
    case "${!item}" in 0|1) ;; *) fail "$item must be 0 or 1 (got '${!item}')" ;; esac
  done
  (( PROFILE_SECONDS >= 1 )) || fail "PROFILE_SECONDS must be >= 1"
  case "$BENCH_MODE" in
    sustainable|stress) ;;
    *) fail "BENCH_MODE must be sustainable or stress (got '$BENCH_MODE')" ;;
  esac
  (( MIN_NODES >= 1 )) || fail "MIN_NODES must be >= 1"
  (( MSG_SIZE >= 1 )) || fail "MSG_SIZE must be >= 1"
  (( SHARD_CONCURRENCY >= 1 )) || fail "SHARD_CONCURRENCY must be >= 1"
  (( SETUP_CONCURRENCY >= 1 )) || fail "SETUP_CONCURRENCY must be >= 1"
  is_number "$ACK_RATIO_MIN" || fail "ACK_RATIO_MIN must be a number"
  awk -v v="$ACK_RATIO_MIN" 'BEGIN { exit !(v >= 0 && v <= 100) }' || \
    fail "ACK_RATIO_MIN must be between 0 and 100"
  is_number "$MAX_SENT_DEFICIT_PCT" || fail "MAX_SENT_DEFICIT_PCT must be a number"
  awk -v v="$MAX_SENT_DEFICIT_PCT" 'BEGIN { exit !(v >= 0 && v <= 100) }' || \
    fail "MAX_SENT_DEFICIT_PCT must be between 0 and 100"

  [[ -n "$CLUSTER_NAME" ]] || fail "CLUSTER_NAME must not be empty"
  [[ -n "$KUBE_CONTEXT" ]] || fail "KUBE_CONTEXT must not be empty"
  [[ -n "$NAMESPACE" ]] || fail "NAMESPACE must not be empty"
  [[ -n "$RELEASE" ]] || fail "RELEASE must not be empty"
  [[ -n "$BASE_URL" ]] || fail "BASE_URL must not be empty"
  [[ -n "$WS_URL" ]] || fail "WS_URL must not be empty"
  [[ -n "$OUT_DIR" ]] || fail "OUT_DIR must not be empty"
  [[ -n "$STATE_DIR" ]] || fail "STATE_DIR must not be empty"
  [[ -n "$BIN_DIR" ]] || fail "BIN_DIR must not be empty"
  [[ -n "$TOKENS_FILE" ]] || fail "TOKENS_FILE must not be empty"
  [[ -n "$AGENT_STATE_FILE" ]] || fail "AGENT_STATE_FILE must not be empty"
  [[ -n "$LOADTEST_BIN" ]] || fail "LOADTEST_BIN must not be empty"
  [[ -n "$AGENT_LOAD_BIN" ]] || fail "AGENT_LOAD_BIN must not be empty"
  [[ -n "$KAFKA_BOOTSTRAP" ]] || fail "KAFKA_BOOTSTRAP must not be empty"
  [[ -n "$MONGO_DB" ]] || fail "MONGO_DB must not be empty"
  for item in KAFKA_GROUP AGENT_EVENTS_GROUP KAFKA_TOPIC KAFKA_DLQ_TOPIC \
    AGENT_EVENTS_TOPIC AGENT_DLQ_TOPIC; do
    [[ -n "${!item:-}" ]] || fail "$item must not be empty"
  done
}

validate_scenarios() {
  local name
  for name in "${SELECTED_SCENARIOS[@]}"; do
    read_scenario "$name"
    if scenario_stress_only "$name" && [[ "$BENCH_MODE" != "stress" ]]; then
      fail "$name is a stress probe; set BENCH_MODE=stress to run it (or use SCENARIOS=all)"
    fi
    if [[ "$SC_KIND" == "agent" ]]; then
      (( SC_USERS >= 1 )) || fail "$name: users must be >= 1"
    else
      (( SC_USERS >= 2 )) || fail "$name: users must be >= 2"
    fi
    is_number "$SC_RATE" || fail "$name: rate must be a number"
    awk -v r="$SC_RATE" 'BEGIN { exit !(r > 0) }' || fail "$name: rate must be > 0"
    if [[ "$SC_KIND" != "agent" ]]; then
      is_number "$SC_DEFICIT_PCT" || fail "$name: sent-deficit threshold must be a number"
      awk -v v="$SC_DEFICIT_PCT" 'BEGIN { exit !(v >= 0 && v <= 100) }' || \
        fail "$name: sent-deficit threshold must be between 0 and 100"
    fi
    [[ -n "$SC_DURATION" && -n "$SC_WARMUP" && -n "$SC_COOLDOWN" ]] || \
      fail "$name: duration/warmup/cooldown must not be empty"
    is_uint "$SC_SHARDS" || fail "$name: shards must be a positive integer"
    (( SC_SHARDS >= 1 )) || fail "$name: shards must be >= 1"
    if [[ "$SC_KIND" == "group" ]]; then
      (( SC_USERS >= SC_SHARDS )) || \
        fail "$name: users ($SC_USERS) must be >= shards ($SC_SHARDS)"
    else
      (( SC_SHARDS == 1 )) || fail "$name: shards must be 1"
    fi
    normalize_ack_flag "$SC_AUTO_ACK" >/dev/null || \
      fail "$name: AUTO_ACK must be 0/1 or true/false"
  done
}

compute_setup_requirements() {
  local name
  MAX_SDK_USERS=0
  MAX_AGENT_USERS=0
  NEED_GROUP=0
  NEED_SDK=0
  NEED_AGENT=0
  for name in "${SELECTED_SCENARIOS[@]}"; do
    read_scenario "$name"
    case "$SC_KIND" in
      group)
        NEED_GROUP=1
        NEED_SDK=1
        if (( SC_USERS > MAX_SDK_USERS )); then
          MAX_SDK_USERS="$SC_USERS"
        fi
        ;;
      agent)
        NEED_AGENT=1
        if (( SC_USERS > MAX_AGENT_USERS )); then
          MAX_AGENT_USERS="$SC_USERS"
        fi
        ;;
      *)
        NEED_SDK=1
        if (( SC_USERS > MAX_SDK_USERS )); then
          MAX_SDK_USERS="$SC_USERS"
        fi
        ;;
    esac
  done
}

print_plan() {
  local name index=0 deficit_note deficit_display
  if [[ "$MAX_SENT_DEFICIT_PCT_SET" == "0" ]]; then
    deficit_note="default ${MAX_SENT_DEFICIT_PCT}%, reconnect-storm 25%"
  else
    deficit_note="${MAX_SENT_DEFICIT_PCT}% for every scenario (explicit override)"
  fi
  cat <<EOF
Nonoka IM Kubernetes benchmark (dry run)
  cluster/context:   $CLUSTER_NAME / $KUBE_CONTEXT
  namespace/release: $NAMESPACE / $RELEASE
  base/ws:           $BASE_URL / $WS_URL
  output:            $OUT_DIR
  state:             $STATE_DIR (tokens=$TOKENS_FILE, agent=$AGENT_STATE_FILE)
  build:             BUILD=$BUILD (loadtest=$LOADTEST_BIN agent-load=$AGENT_LOAD_BIN)
  setup:             SKIP_SETUP=$SKIP_SETUP (fresh setup when 0)
  kind limit:        MIN_NODES=$MIN_NODES ready node(s)
  kafka gates:       group=$KAFKA_GROUP agent-group=$AGENT_EVENTS_GROUP
  bench mode:        BENCH_MODE=$BENCH_MODE (deficit gate: $deficit_note)
  sdk p2p:           SDK_PIPELINE=$SDK_PIPELINE SDK_INFLIGHT=$SDK_INFLIGHT
  resource evidence: CAPTURE_CGROUP=$CAPTURE_CGROUP (kubelet /metrics/cadvisor per node)
  cpu profiles:      PROFILE=$PROFILE PROFILE_SECONDS=$PROFILE_SECONDS
  pprof token:       $([[ -n "$OBSERVABILITY_PPROF_TOKEN" ]] && echo "set via OBSERVABILITY_PPROF_TOKEN (not printed)" || echo "not set")
  scenarios:         ${SELECTED_SCENARIOS[*]}

  scenarios (mode-adjusted defaults; env overrides are applied):
EOF
  for name in "${SELECTED_SCENARIOS[@]}"; do
    index=$((index + 1))
    read_scenario "$name"
    if [[ -n "$SC_DEFICIT_PCT" ]]; then
      deficit_display="${SC_DEFICIT_PCT}%"
    else
      deficit_display="n/a"
    fi
    printf '    %d. %-16s kind=%-9s mode=%-5s users=%-4s rate=%-5s duration=%-4s warmup=%-3s cooldown=%-3s shards=%s auto_ack=%s deficit_max=%s\n' \
      "$index" "$name" "$SC_KIND" "$SC_MODE" "$SC_USERS" "$SC_RATE" "$SC_DURATION" \
      "$SC_WARMUP" "$SC_COOLDOWN" "$SC_SHARDS" "$SC_AUTO_ACK" "$deficit_display"
  done
  cat <<EOF

  Measured flow:
    1. verify context/namespace/Deployments and gateway /healthz + /readyz
    2. build stale binaries (unless BUILD=0)
    3. register/login tokens and create group/agent state outside the window
    4. write environment.txt and preflight Kafka/Mongo/Postgres discovery
    5. for each scenario: snapshot /metrics + top + Kafka/DLQ + cAdvisor,
       start optional 30s CPU profiles, run load, wait for Kafka Stable/lag 0,
       snapshot again, summarise resource pressure, evaluate gates
    6. write per-scenario summary.json/summary.md and an overall summary

  DRY_RUN=1 made no cluster, Docker, build or network calls.
EOF
}

count_tokens() {
  local file="$1"
  [[ -f "$file" ]] || { echo 0; return 0; }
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
  ' "$src" >"$dst"
  chmod 600 "$dst" 2>/dev/null || true
}

file_age_seconds() {
  local file="$1" mtime now
  mtime="$(stat -c %Y "$file" 2>/dev/null || stat -f %m "$file" 2>/dev/null || echo 0)"
  now="$(date +%s)"
  if [[ "$mtime" =~ ^[0-9]+$ ]] && (( mtime > 0 )); then
    echo $((now - mtime))
  else
    echo 0
  fi
}

binary_stale() {
  local out="$1"
  shift
  [[ -x "$out" ]] || return 0
  local dir newer
  for dir in "$@"; do
    [[ -d "$dir" ]] || continue
    newer="$(find "$dir" -name '*.go' -newer "$out" -print 2>/dev/null | head -n 1 || true)"
    if [[ -n "$newer" ]]; then
      return 0
    fi
  done
  if [[ "$ROOT/go.mod" -nt "$out" ]] || { [[ -f "$ROOT/go.sum" ]] && [[ "$ROOT/go.sum" -nt "$out" ]]; }; then
    return 0
  fi
  return 1
}

build_binary() {
  local out="$1" pkg="$2"
  shift 2
  if [[ "$BUILD" == "0" ]]; then
    [[ -x "$out" ]] || fail "BUILD=0 but $out is missing or not executable"
    info "BUILD=0: reusing $out"
    return 0
  fi
  if binary_stale "$out" "$@"; then
    command -v go >/dev/null 2>&1 || fail "Go toolchain not found; cannot build $out"
    info "building $out"
    mkdir -p "$(dirname -- "$out")"
    (cd "$ROOT" && go build -o "$out" "$pkg") || fail "failed to build $pkg into $out"
  else
    info "reusing up-to-date $out"
  fi
}

build_binaries() {
  if (( NEED_SDK == 0 && NEED_AGENT == 0 )); then
    return 0
  fi
  if (( NEED_SDK == 1 )); then
    build_binary "$LOADTEST_BIN" ./test/loadtest \
      "$ROOT/test/loadtest" "$ROOT/pkg/sdk" "$ROOT/api/im/v1"
  fi
  if (( NEED_AGENT == 1 )); then
    build_binary "$AGENT_LOAD_BIN" ./cmd/agent-load \
      "$ROOT/cmd/agent-load" "$ROOT/pkg/sdk" "$ROOT/api/im/v1"
  fi
}

wait_for_app_deployments() {
  local timeout_seconds="${1:-300}"
  local deadline=$((SECONDS + timeout_seconds))
  local names name desired available all_ready
  while :; do
    names="$(kcn get deployment -l 'app.kubernetes.io/name=nonoka-im' \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null || true)"
    if [[ -n "$names" ]]; then
      all_ready=1
      while IFS= read -r name; do
        [[ -n "$name" ]] || continue
        desired="$(kcn get deployment "$name" -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 0)"
        available="$(kcn get deployment "$name" -o jsonpath='{.status.availableReplicas}' 2>/dev/null || echo 0)"
        if (( $(num_or_zero "$available") < $(num_or_zero "$desired") )); then
          all_ready=0
          break
        fi
      done <<<"$names"
      if (( all_ready == 1 )); then
        return 0
      fi
    fi
    if (( SECONDS >= deadline )); then
      kcn get pods -o wide >&2 || true
      return 1
    fi
    sleep 2
  done
}

wait_for_gateway() {
  local deadline=$((SECONDS + HEALTH_TIMEOUT)) health ready
  health="${BASE_URL%/}/healthz"
  ready="${BASE_URL%/}/readyz"
  while :; do
    if curl -fsS --max-time 5 "$health" >/dev/null 2>&1 &&
      curl -fsS --max-time 5 "$ready" >/dev/null 2>&1; then
      info "gateway health/readiness reachable at ${BASE_URL%/}"
      return 0
    fi
    if (( SECONDS >= deadline )); then
      fail "gateway /healthz and /readyz did not become reachable at ${BASE_URL%/} within ${HEALTH_TIMEOUT}s"
    fi
    sleep 2
  done
}

preflight_cluster() {
  k8s_require_context
  k8s_require_namespace

  local total_nodes ready_nodes
  total_nodes="$(kc get nodes -o json | jq '.items | length')" || \
    fail "cannot query nodes with context '$KUBE_CONTEXT'"
  ready_nodes="$(kc get nodes -o json | jq '[.items[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length')" || \
    fail "cannot query Ready nodes with context '$KUBE_CONTEXT'"
  info "nodes: ${ready_nodes}/${total_nodes} Ready (required ${MIN_NODES})"
  (( ready_nodes >= MIN_NODES )) || \
    fail "only ${ready_nodes} Ready node(s); the benchmark requires ${MIN_NODES}. Use the HA lab (make k8s-up) or set MIN_NODES explicitly."

  info "waiting for application Deployments to be available (timeout ${KUBE_TIMEOUT}s)"
  wait_for_app_deployments "$KUBE_TIMEOUT" || \
    fail "application Deployments did not become available within ${KUBE_TIMEOUT}s"
  wait_for_gateway

  if run_with_timeout 30 kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" top nodes >/dev/null 2>&1; then
    info "kubectl top nodes works"
  else
    warn "kubectl top nodes is unavailable (metrics-server); top gates/evidence will be marked skipped"
  fi

  if [[ -z "$KAFKA_POD" ]]; then
    KAFKA_POD="$(discover_kafka_pod || true)"
  fi
  if [[ -n "$KAFKA_POD" ]] && kcn get pod "$KAFKA_POD" >/dev/null 2>&1; then
    KAFKA_OK=1
    KAFKA_POD_OK="$KAFKA_POD"
  else
    KAFKA_OK=0
    KAFKA_POD=""
    warn "Kafka pod not discovered; Kafka lag/DLQ gates will be marked skipped"
  fi

  if [[ -z "$MONGO_POD" ]]; then
    MONGO_POD="$(discover_mongo_pod || true)"
  fi
  if [[ -n "$MONGO_POD" ]] && kcn get pod "$MONGO_POD" >/dev/null 2>&1; then
    MONGO_OK=1
    MONGO_POD_OK="$MONGO_POD"
  else
    MONGO_OK=0
    MONGO_POD=""
    warn "MongoDB pod not discovered; agent duplicate-reply gate will be marked skipped"
  fi

  if [[ -z "$POSTGRES_POD" ]]; then
    POSTGRES_POD="$(discover_postgres_pod || true)"
  fi
  if [[ -n "$POSTGRES_POD" ]] && kcn get pod "$POSTGRES_POD" >/dev/null 2>&1; then
    POSTGRES_OK=1
    POSTGRES_POD_OK="$POSTGRES_POD"
  else
    POSTGRES_OK=0
    POSTGRES_POD=""
    warn "PostgreSQL pod not discovered; agent queue-drain gate will be marked skipped"
  fi

  if [[ -n "$KAFKA_POD_OK" ]]; then
    info "dependencies: kafka=$KAFKA_POD_OK mongo=${MONGO_POD_OK:-<none>} postgres=${POSTGRES_POD_OK:-<none>}"
  else
    info "dependencies: kafka=<none> mongo=${MONGO_POD_OK:-<none>} postgres=${POSTGRES_POD_OK:-<none>}"
  fi
}

state_context_key() {
  local cluster_uid
  cluster_uid="$(kc get namespace kube-system -o jsonpath='{.metadata.uid}' 2>/dev/null || true)"
  printf 'context=%s\ncluster_uid=%s\nnamespace=%s\nrelease=%s\nbase_url=%s\n' \
    "$KUBE_CONTEXT" "$cluster_uid" "$NAMESPACE" "$RELEASE" "$BASE_URL"
}

ensure_state_context() {
  mkdir -p "$STATE_DIR"
  chmod 700 "$STATE_DIR" 2>/dev/null || true
  local context_file="$STATE_DIR/context.txt" current
  current="$(state_context_key)"
  if [[ -f "$context_file" ]]; then
    if [[ "$(cat "$context_file")" != "$current" ]]; then
      if [[ "$SKIP_SETUP" == "1" ]]; then
        warn "SKIP_SETUP=1 but cached state belongs to a different cluster/context; auth/group gates may fail"
      else
        info "cluster/context changed; clearing cached tokens, groups and agent state"
        rm -f "$TOKENS_FILE" "$AGENT_STATE_FILE"
        rm -f "$STATE_DIR"/group-topic-*.txt
      fi
    fi
  elif [[ -f "$TOKENS_FILE" || -f "$AGENT_STATE_FILE" ]]; then
    if [[ "$SKIP_SETUP" == "0" ]]; then
      info "cached state has no cluster fingerprint; regenerating to avoid stale JWTs/groups"
      rm -f "$TOKENS_FILE" "$AGENT_STATE_FILE"
      rm -f "$STATE_DIR"/group-topic-*.txt
    fi
  fi
  printf '%s\n' "$current" >"$context_file"
  chmod 600 "$context_file" 2>/dev/null || true
}

ensure_token_pool() {
  local need="$1" have age
  [[ "$need" -ge 2 ]] || return 0
  mkdir -p "$STATE_DIR" "$OUT_DIR/setup"
  chmod 700 "$STATE_DIR" 2>/dev/null || true
  mkdir -p "$(dirname -- "$TOKENS_FILE")"

  if [[ -s "$TOKENS_FILE" ]]; then
    have="$(count_tokens "$TOKENS_FILE")"
    age="$(file_age_seconds "$TOKENS_FILE")"
    if [[ "$SKIP_SETUP" == "1" ]]; then
      (( have >= need )) || fail "SKIP_SETUP=1 but $TOKENS_FILE has $have usable tokens (need $need)"
      if (( age > TOKEN_MAX_AGE_SECONDS )); then
        warn "reusing tokens older than ${TOKEN_MAX_AGE_SECONDS}s (age ${age}s); expect auth failures if the JWT TTL expired"
      fi
      info "SKIP_SETUP=1: reusing $have tokens from $TOKENS_FILE"
      return 0
    fi
    if (( have >= need && age <= TOKEN_MAX_AGE_SECONDS )); then
      info "reusing $have cached tokens from $TOKENS_FILE (age ${age}s)"
      return 0
    fi
    info "cached token pool is stale or too small (have=$have need=$need age=${age}s); regenerating"
    rm -f "$TOKENS_FILE"
    rm -f "$STATE_DIR"/group-topic-*.txt
  elif [[ "$SKIP_SETUP" == "1" ]]; then
    fail "SKIP_SETUP=1 but $TOKENS_FILE does not exist"
  fi

  setup_sdk_tokens "$need" "$TOKENS_FILE" "$OUT_DIR/setup/token-setup.log" || \
    fail "token setup failed; see $OUT_DIR/setup/token-setup.log"
  have="$(count_tokens "$TOKENS_FILE")"
  (( have >= need )) || fail "token setup produced $have usable tokens (need $need)"
  info "token pool ready: $have tokens in $TOKENS_FILE"
}

ensure_group_topic() {
  local scenario="$1" tokens="$2" topic_file topic
  topic_file="$STATE_DIR/group-topic-${scenario}.txt"
  if [[ -s "$topic_file" ]]; then
    topic="$(tr -d '[:space:]' <"$topic_file")"
    if [[ "$SKIP_SETUP" == "1" || -n "$topic" ]]; then
      info "reusing group topic for $scenario: $topic"
      printf '%s' "$topic"
      return 0
    fi
  fi
  if [[ "$SKIP_SETUP" == "1" ]]; then
    fail "SKIP_SETUP=1 but $topic_file is missing; cannot reuse the $scenario group"
  fi
  mkdir -p "$OUT_DIR/setup"
  info "creating the $scenario group outside the measured window"
  "$LOADTEST_BIN" \
    -group-setup \
    -tokens-file "$tokens" \
    -group-topic-out "$topic_file" \
    -base-url "$BASE_URL" \
    -timeout 10s \
    >>"$OUT_DIR/setup/group-setup.log" 2>&1 || {
      tail -n 40 "$OUT_DIR/setup/group-setup.log" >&2 || true
      fail "group setup failed for $scenario"
    }
  topic="$(tr -d '[:space:]' <"$topic_file")"
  [[ -n "$topic" ]] || fail "group setup for $scenario produced an empty topic"
  info "group topic for $scenario: $topic"
  printf '%s' "$topic"
}

ensure_agent_state() {
  local need="$1" have age
  [[ "$need" -ge 1 ]] || return 0
  mkdir -p "$STATE_DIR"
  chmod 700 "$STATE_DIR" 2>/dev/null || true

  if [[ -s "$AGENT_STATE_FILE" ]]; then
    have="$(jq -r '.users | length' "$AGENT_STATE_FILE" 2>/dev/null || echo 0)"
    age="$(file_age_seconds "$AGENT_STATE_FILE")"
    if [[ "$SKIP_SETUP" == "1" ]]; then
      (( have >= need )) || fail "SKIP_SETUP=1 but $AGENT_STATE_FILE has $have users (need $need)"
      if (( age > TOKEN_MAX_AGE_SECONDS )); then
        warn "reusing agent state older than ${TOKEN_MAX_AGE_SECONDS}s (age ${age}s); expect auth failures if the JWT TTL expired"
      fi
      info "SKIP_SETUP=1: reusing agent state with $have users"
      return 0
    fi
    if (( have >= need && age <= TOKEN_MAX_AGE_SECONDS )); then
      info "reusing agent state with $have users (age ${age}s)"
      return 0
    fi
    info "agent state is stale or too small (users=$have need=$need age=${age}s); regenerating"
    rm -f "$AGENT_STATE_FILE"
  elif [[ "$SKIP_SETUP" == "1" ]]; then
    fail "SKIP_SETUP=1 but $AGENT_STATE_FILE does not exist"
  fi

  mkdir -p "$OUT_DIR/setup"
  info "running agent-load setup for $need users outside the measured window"
  "$AGENT_LOAD_BIN" \
    -setup-only \
    -users "$need" \
    -hot-agents "$AGENT_HOT_AGENTS" \
    -base-url "$BASE_URL" \
    -gateways "$WS_URL" \
    -setup-concurrency "$SETUP_CONCURRENCY" \
    -state-file "$AGENT_STATE_FILE" \
    >>"$OUT_DIR/setup/agent-setup.log" 2>&1 || {
      tail -n 60 "$OUT_DIR/setup/agent-setup.log" >&2 || true
      fail "agent-load setup failed; see $OUT_DIR/setup/agent-setup.log"
    }
  have="$(jq -r '.users | length' "$AGENT_STATE_FILE" 2>/dev/null || echo 0)"
  (( have >= need )) || fail "agent setup produced $have users (need $need)"
  info "agent state ready: $have users in $AGENT_STATE_FILE"
}

setup_state() {
  if (( NEED_SDK == 1 )); then
    ensure_token_pool "$MAX_SDK_USERS"
  fi
  if (( NEED_AGENT == 1 )); then
    ensure_agent_state "$MAX_AGENT_USERS"
  fi
}

capture_top() {
  local dir="$1" phase="$2"
  mkdir -p "$dir/top"
  if run_with_timeout 30 kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" top pods >"$dir/top/pods-${phase}.txt" 2>"$dir/top/pods-${phase}.err"; then
    rm -f "$dir/top/pods-${phase}.err"
  else
    TOP_SCENARIO_OK=0
    echo "kubectl top pods failed; see top/pods-${phase}.err" >"$dir/top/pods-${phase}.txt"
  fi
  if run_with_timeout 30 kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" top nodes >"$dir/top/nodes-${phase}.txt" 2>"$dir/top/nodes-${phase}.err"; then
    rm -f "$dir/top/nodes-${phase}.err"
  else
    TOP_SCENARIO_OK=0
    echo "kubectl top nodes failed; see top/nodes-${phase}.err" >"$dir/top/nodes-${phase}.txt"
  fi
}

# capture_cgroup_phase snapshots the kubelet cAdvisor endpoint through the
# node proxy for every node, keeping only the lab namespace. The endpoint may
# be unavailable (RBAC, kubelet flags, non-cAdvisor runtimes); callers must
# treat that as skipped evidence, never as a pass or a scenario failure.
capture_cgroup_phase() {
  local dir="$1" phase="$2"
  local cgdir="$dir/cgroup"
  local log="$cgdir/availability.log"
  local nodes node safe tmp err captured=0
  mkdir -p "$cgdir"
  : >>"$log"

  if ! nodes="$(kc get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null)"; then
    printf '%s all FAIL node-list-error\n' "$phase" >>"$log"
    return 1
  fi
  if [[ -z "$nodes" ]]; then
    printf '%s all FAIL no-nodes\n' "$phase" >>"$log"
    return 1
  fi

  while IFS= read -r node; do
    [[ -n "$node" ]] || continue
    safe="$(printf '%s' "$node" | tr -c 'A-Za-z0-9._-' '_')"
    tmp="$cgdir/${safe}-${phase}.prom.tmp"
    err="$cgdir/${safe}-${phase}.err"
    rm -f "$tmp" "$cgdir/${safe}-${phase}.prom"
    if run_with_timeout 30 kubectl --context "$KUBE_CONTEXT" get --raw \
      "/api/v1/nodes/${node}/proxy/metrics/cadvisor" 2>"$err" |
      awk -v ns="$NAMESPACE" '
        /^#/ { print; next }
        index($0, "namespace=\"" ns "\"") { print }
      ' >"$tmp"; then
      if [[ -s "$tmp" ]]; then
        mv "$tmp" "$cgdir/${safe}-${phase}.prom"
        rm -f "$err"
        captured=$((captured + 1))
        printf '%s %s OK cAdvisor\n' "$phase" "$node" >>"$log"
      else
        rm -f "$tmp"
        printf '%s %s FAIL empty-filtered-output\n' "$phase" "$node" >>"$log"
      fi
    else
      rm -f "$tmp"
      printf '%s %s FAIL %s\n' "$phase" "$node" \
        "$(head -n 2 "$err" 2>/dev/null | tr '\n' ' ' | cut -c1-240)" >>"$log"
    fi
  done <<<"$nodes"

  if (( captured == 0 )) && (( CGROUP_WARNED == 0 )); then
    warn "cAdvisor kubelet proxy is unavailable; resource_evidence will be skipped (see ${cgdir#"$OUT_DIR"/}/availability.log)"
    CGROUP_WARNED=1
  fi
  (( captured > 0 ))
}

write_cgroup_window() {
  local dir="$1"
  [[ -n "$CGROUP_WINDOW_START" && -n "$CGROUP_WINDOW_END" ]] || return 0
  mkdir -p "$dir/cgroup"
  jq -n --argjson before "$CGROUP_WINDOW_START" --argjson after "$CGROUP_WINDOW_END" \
    '{before_unix:$before,after_unix:$after}' >"$dir/cgroup/window.json"
}

write_skip_resources() {
  local dir="$1" reason="$2"
  mkdir -p "$dir"
  jq -n --arg reason "$reason" '{status:"skip",reason:$reason,containers:[],components:{}}' \
    >"$dir/resources.json"
  {
    echo "# Resource pressure evidence"
    echo
    echo "- Status: **skip**"
    echo "- Reason: $reason"
    echo
    echo "> CPU/memory pressure evidence was not available. The resource_evidence gate is skipped, not passed."
  } >"$dir/resources.md"
}

# summarize_cgroup runs the host-side cgroup parser. Python is optional: when
# it or the helper is missing the evidence is marked skipped.
summarize_cgroup() {
  local dir="$1" kind="$2" require="gateway,msgworker" helper="$ROOT/scripts/lib/cgroup_summary.py"
  if [[ "$CAPTURE_CGROUP" != "1" ]]; then
    write_skip_resources "$dir" "CAPTURE_CGROUP=0"
    return 0
  fi
  if [[ "$CGROUP_BEFORE_OK" != "1" || "$CGROUP_AFTER_OK" != "1" ]]; then
    write_skip_resources "$dir" "kubelet /metrics/cadvisor before/after snapshots were unavailable; see cgroup/availability.log"
    return 0
  fi
  if ! command -v python3 >/dev/null 2>&1; then
    warn "python3 is unavailable; resource pressure not summarised (resource_evidence skipped)"
    write_skip_resources "$dir" "python3 is unavailable; cannot summarise cAdvisor snapshots"
    return 0
  fi
  if [[ ! -f "$helper" ]]; then
    warn "cgroup summary helper is missing; resource pressure not summarised"
    write_skip_resources "$dir" "scripts/lib/cgroup_summary.py is missing"
    return 0
  fi
  if [[ "$kind" == "agent" ]]; then
    require="gateway,msgworker,agent-worker"
  fi
  if ! python3 "$helper" \
    --scenario-dir "$dir" \
    --namespace "$NAMESPACE" \
    --require "$require" \
    --window-start "$CGROUP_WINDOW_START" \
    --window-end "$CGROUP_WINDOW_END" \
    >/dev/null 2>"$dir/cgroup/summary.log"; then
    warn "cgroup summary failed; see ${dir#"$OUT_DIR"/}/cgroup/summary.log"
    write_skip_resources "$dir" "cgroup summary failed; see cgroup/summary.log"
  fi
}

# start_profiles launches one pprof CPU sample per component in the
# background. Errors (pprof disabled, 401, 404, no wget) are warnings only.
start_profiles() {
  local dir="$1"
  PROFILE_PIDS=()
  [[ "$PROFILE" == "1" ]] || return 0
  mkdir -p "$dir/metrics/profiles"
  local spec component port pod file
  for spec in gateway:8000 msgworker:18001; do
    component="${spec%%:*}"
    port="${spec##*:}"
    pod="$(discover_pods "$component" 2>/dev/null | head -n 1 || true)"
    if [[ -z "$pod" ]]; then
      warn "PROFILE=1 but no Running $component pod was found; skipping its CPU profile"
      continue
    fi
    file="$dir/metrics/profiles/${component}-${pod}.pprof"
    info "capturing ${PROFILE_SECONDS}s CPU profile from $component/$pod (port $port)"
    (
      local -a cmd=(exec "$pod" -- wget -qO-)
      if [[ -n "$OBSERVABILITY_PPROF_TOKEN" ]]; then
        cmd+=(--header="Authorization: Bearer ${OBSERVABILITY_PPROF_TOKEN}")
      fi
      cmd+=("http://127.0.0.1:${port}/debug/pprof/profile?seconds=${PROFILE_SECONDS}")
      if run_with_timeout "$((PROFILE_SECONDS + 30))" kcn "${cmd[@]}" \
        >"$file" 2>"${file}.err" && [[ -s "$file" ]]; then
        rm -f "${file}.err"
        printf 'ok\n' >"${file}.status"
        exit 0
      fi
      rm -f "$file"
      printf 'failed\n' >"${file}.status"
      exit 1
    ) &
    PROFILE_PIDS+=("$!")
  done
}

stop_profiles() {
  local dir="$1" pid failed=0
  (( ${#PROFILE_PIDS[@]} > 0 )) || return 0
  for pid in "${PROFILE_PIDS[@]}"; do
    if ! wait "$pid" 2>/dev/null; then
      failed=1
    fi
  done
  PROFILE_PIDS=()
  if (( failed == 1 )); then
    local status err
    for status in "$dir"/metrics/profiles/*.pprof.status; do
      [[ -f "$status" ]] || continue
      [[ "$(cat "$status" 2>/dev/null)" == "failed" ]] || continue
      err="${status%.status}.err"
      if [[ -s "$err" ]]; then
        warn "CPU profile failed: $(basename "${status%.pprof.status}") ($(head -n 1 "$err" | cut -c1-200))"
      else
        warn "CPU profile failed: $(basename "${status%.pprof.status}") (pprof disabled, unauthorized or unsupported?)"
      fi
    done
  fi
}

sum_lag_from_describe() {
  awk '
    /^GROUP[[:space:]]/ {
      for (i = 1; i <= NF; i++) if ($i == "LAG") col = i
      next
    }
    col > 0 && $col ~ /^[0-9]+$/ { total += $col }
    END { if (col == 0) print "unknown"; else print total + 0 }
  '
}

wait_group_stable() {
  local group="$1" timeout="$2"
  local deadline=$((SECONDS + timeout)) state="unknown" lag="unknown" out
  while :; do
    if out="$(kafka_group_describe "$group" 2>/dev/null)"; then
      lag="$(printf '%s\n' "$out" | sum_lag_from_describe)"
      state="$(kafka_group_state "$group" 2>/dev/null || true)"
      [[ -n "$state" ]] || state="unknown"
      if [[ "$lag" == "0" && "$state" == "Stable" ]]; then
        WAIT_GROUP_STATE="$state"
        WAIT_GROUP_LAG="$lag"
        return 0
      fi
    else
      state="missing"
      lag="unknown"
    fi
    if (( SECONDS >= deadline )); then
      WAIT_GROUP_STATE="$state"
      WAIT_GROUP_LAG="$lag"
      return 1
    fi
    sleep 2
  done
}

dlq_offset() {
  local topic="$1" value
  if [[ "$KAFKA_OK" != "1" ]]; then
    echo "unknown"
    return 0
  fi
  if value="$(kafka_topic_end_offsets "$topic" 2>/dev/null)"; then
    echo "$value"
  else
    echo "unknown"
  fi
}

capture_kafka_before() {
  local dir="$1" kind="$2"
  mkdir -p "$dir/kafka"
  KAFKA_IM_BEFORE_STATE="unknown"
  KAFKA_IM_BEFORE_LAG="unknown"
  KAFKA_AGENT_BEFORE_STATE="unknown"
  KAFKA_AGENT_BEFORE_LAG="unknown"
  DLQ_IM_BEFORE="unknown"
  DLQ_AGENT_BEFORE="unknown"

  if [[ "$KAFKA_OK" != "1" ]]; then
    echo "Kafka pod/CLI unavailable; snapshot skipped" >"$dir/kafka/${KAFKA_GROUP}-before.txt"
    echo "Kafka pod/CLI unavailable; snapshot skipped" >"$dir/kafka/${AGENT_EVENTS_GROUP}-before.txt"
    echo "unavailable" >"$dir/kafka/dlq-before.txt"
    return 0
  fi

  if kafka_group_describe "$KAFKA_GROUP" >"$dir/kafka/${KAFKA_GROUP}-before.txt" 2>&1; then
    KAFKA_IM_BEFORE_LAG="$(sum_lag_from_describe <"$dir/kafka/${KAFKA_GROUP}-before.txt")"
    KAFKA_IM_BEFORE_STATE="$(kafka_group_state "$KAFKA_GROUP" 2>/dev/null || echo unknown)"
    [[ -n "$KAFKA_IM_BEFORE_STATE" ]] || KAFKA_IM_BEFORE_STATE="unknown"
  else
    KAFKA_IM_BEFORE_STATE="missing"
  fi

  if [[ "$kind" == "agent" ]]; then
    if kafka_group_describe "$AGENT_EVENTS_GROUP" >"$dir/kafka/${AGENT_EVENTS_GROUP}-before.txt" 2>&1; then
      KAFKA_AGENT_BEFORE_LAG="$(sum_lag_from_describe <"$dir/kafka/${AGENT_EVENTS_GROUP}-before.txt")"
      KAFKA_AGENT_BEFORE_STATE="$(kafka_group_state "$AGENT_EVENTS_GROUP" 2>/dev/null || echo unknown)"
      [[ -n "$KAFKA_AGENT_BEFORE_STATE" ]] || KAFKA_AGENT_BEFORE_STATE="unknown"
    else
      KAFKA_AGENT_BEFORE_STATE="missing"
    fi
  fi

  DLQ_IM_BEFORE="$(dlq_offset "$KAFKA_DLQ_TOPIC")"
  DLQ_AGENT_BEFORE="$(dlq_offset "$AGENT_DLQ_TOPIC")"
  printf 'im=%s agent=%s\n' "$DLQ_IM_BEFORE" "$DLQ_AGENT_BEFORE" >"$dir/kafka/dlq-before.txt"
}

capture_kafka_after() {
  local dir="$1" kind="$2"
  KAFKA_IM_AFTER_STATE="unknown"
  KAFKA_IM_AFTER_LAG="unknown"
  KAFKA_AGENT_AFTER_STATE="unknown"
  KAFKA_AGENT_AFTER_LAG="unknown"
  DLQ_IM_AFTER="unknown"
  DLQ_AGENT_AFTER="unknown"

  if [[ "$KAFKA_OK" != "1" ]]; then
    echo "Kafka pod/CLI unavailable; snapshot skipped" >"$dir/kafka/${KAFKA_GROUP}-after.txt"
    echo "Kafka pod/CLI unavailable; snapshot skipped" >"$dir/kafka/${AGENT_EVENTS_GROUP}-after.txt"
    echo "unavailable" >"$dir/kafka/dlq-after.txt"
    return 0
  fi

  if wait_group_stable "$KAFKA_GROUP" "$LAG_TIMEOUT"; then
    KAFKA_IM_AFTER_STATE="$WAIT_GROUP_STATE"
    KAFKA_IM_AFTER_LAG="$WAIT_GROUP_LAG"
  else
    KAFKA_IM_AFTER_STATE="$WAIT_GROUP_STATE"
    KAFKA_IM_AFTER_LAG="$WAIT_GROUP_LAG"
    warn "Kafka group $KAFKA_GROUP did not reach Stable/lag 0 within ${LAG_TIMEOUT}s (state=$KAFKA_IM_AFTER_STATE lag=$KAFKA_IM_AFTER_LAG)"
  fi
  kafka_group_describe "$KAFKA_GROUP" >"$dir/kafka/${KAFKA_GROUP}-after.txt" 2>&1 || true

  if [[ "$kind" == "agent" ]]; then
    if wait_group_stable "$AGENT_EVENTS_GROUP" "$LAG_TIMEOUT"; then
      KAFKA_AGENT_AFTER_STATE="$WAIT_GROUP_STATE"
      KAFKA_AGENT_AFTER_LAG="$WAIT_GROUP_LAG"
    else
      KAFKA_AGENT_AFTER_STATE="$WAIT_GROUP_STATE"
      KAFKA_AGENT_AFTER_LAG="$WAIT_GROUP_LAG"
      warn "Kafka group $AGENT_EVENTS_GROUP did not reach Stable/lag 0 within ${LAG_TIMEOUT}s (state=$KAFKA_AGENT_AFTER_STATE lag=$KAFKA_AGENT_AFTER_LAG)"
    fi
    kafka_group_describe "$AGENT_EVENTS_GROUP" >"$dir/kafka/${AGENT_EVENTS_GROUP}-after.txt" 2>&1 || true
  fi

  DLQ_IM_AFTER="$(dlq_offset "$KAFKA_DLQ_TOPIC")"
  DLQ_AGENT_AFTER="$(dlq_offset "$AGENT_DLQ_TOPIC")"
  printf 'im=%s agent=%s\n' "$DLQ_IM_AFTER" "$DLQ_AGENT_AFTER" >"$dir/kafka/dlq-after.txt"
}

capture_metrics_pair() {
  local dir="$1" kind="$2" phase="$3"
  local target="$dir/metrics/$phase"
  mkdir -p "$target/gateway" "$target/msgworker"
  capture_component_metrics gateway "$target/gateway" || true
  capture_component_metrics msgworker "$target/msgworker" || true
  if [[ "$kind" == "agent" ]]; then
    mkdir -p "$target/agent-worker"
    capture_component_metrics agent-worker "$target/agent-worker" || true
  fi
}

dir_has_prom() {
  compgen -G "$1/*.prom" >/dev/null 2>&1
}

metric_sum_dir() {
  local dir="$1" metric="$2" label_re="${3:-}"
  local file value found=0 total=0
  for file in "$dir"/*.prom; do
    [[ -f "$file" ]] || continue
    if value="$(metric_sum "$file" "$metric" "$label_re" 2>/dev/null)"; then
      total=$((total + value))
      found=1
    fi
  done
  (( found == 1 )) || return 1
  printf '%s' "$total"
}

metric_triplet() {
  local before_dir="$1" after_dir="$2" metric="$3" label_re="${4:-}"
  local b="" a="" jb ja delta="null" reset="false"
  if b="$(metric_sum_dir "$before_dir" "$metric" "$label_re")"; then
    jb="$(jq -n --argjson v "$b" '{present:true,value:$v}')"
  else
    jb='{"present":false}'
  fi
  if a="$(metric_sum_dir "$after_dir" "$metric" "$label_re")"; then
    ja="$(jq -n --argjson v "$a" '{present:true,value:$v}')"
  else
    ja='{"present":false}'
  fi
  if [[ -n "$b" && -n "$a" ]]; then
    delta=$((a - b))
    if (( delta < 0 )); then
      reset="true"
    fi
  fi
  jq -n --argjson before "$jb" --argjson after "$ja" \
    --argjson delta "$delta" --argjson reset "$reset" \
    '{before:$before,after:$after,delta:$delta,reset_suspected:$reset}'
}

write_metrics_json() {
  local dir="$1" kind="$2"
  local before="$dir/metrics/before" after="$dir/metrics/after"
  local captured_gateway=false captured_msgworker=false captured_agent=false
  if dir_has_prom "$before/gateway" && dir_has_prom "$after/gateway"; then
    captured_gateway=true
  fi
  if dir_has_prom "$before/msgworker" && dir_has_prom "$after/msgworker"; then
    captured_msgworker=true
  fi
  if [[ "$kind" == "agent" ]] && \
    dir_has_prom "$before/agent-worker" && dir_has_prom "$after/agent-worker"; then
    captured_agent=true
  fi

  local gw_published gw_pushed gw_push_dropped gw_control_dropped gw_receipt_dropped gw_shutdown
  local mw_consumed mw_processed mw_push_attempts mw_push_failed mw_push_dropped mw_dlq
  local aw_runs aw_dispatch aw_stale_requeued aw_stale_failed aw_failures
  gw_published="$(metric_triplet "$before/gateway" "$after/gateway" nonoka_gateway_messages_published_total)"
  gw_pushed="$(metric_triplet "$before/gateway" "$after/gateway" nonoka_gateway_messages_pushed_total)"
  gw_push_dropped="$(metric_triplet "$before/gateway" "$after/gateway" nonoka_gateway_push_dropped_total)"
  gw_control_dropped="$(metric_triplet "$before/gateway" "$after/gateway" nonoka_gateway_control_dropped_total)"
  gw_receipt_dropped="$(metric_triplet "$before/gateway" "$after/gateway" nonoka_gateway_receipt_dropped_total)"
  gw_shutdown="$(metric_triplet "$before/gateway" "$after/gateway" nonoka_gateway_shutdown_timeout_total)"

  mw_consumed="$(metric_triplet "$before/msgworker" "$after/msgworker" nonoka_msgworker_messages_consumed_total)"
  mw_processed="$(metric_triplet "$before/msgworker" "$after/msgworker" nonoka_msgworker_messages_processed_total)"
  mw_push_attempts="$(metric_triplet "$before/msgworker" "$after/msgworker" nonoka_msgworker_push_attempts_total)"
  mw_push_failed="$(metric_triplet "$before/msgworker" "$after/msgworker" nonoka_msgworker_push_failed_total)"
  mw_push_dropped="$(metric_triplet "$before/msgworker" "$after/msgworker" nonoka_msgworker_push_dropped_total)"
  mw_dlq="$(metric_triplet "$before/msgworker" "$after/msgworker" nonoka_msgworker_kafka_dlq_total)"

  aw_runs='{"present":false}'
  aw_dispatch='{"present":false}'
  aw_stale_requeued='{"present":false}'
  aw_stale_failed='{"present":false}'
  aw_failures='{"present":false}'
  if [[ "$kind" == "agent" ]]; then
    aw_runs="$(metric_triplet "$before/agent-worker" "$after/agent-worker" nonoka_agent_worker_runs_total)"
    aw_dispatch="$(metric_triplet "$before/agent-worker" "$after/agent-worker" nonoka_agent_worker_dispatch_total)"
    aw_stale_requeued="$(metric_triplet "$before/agent-worker" "$after/agent-worker" nonoka_agent_worker_stale_runs_requeued_total)"
    aw_stale_failed="$(metric_triplet "$before/agent-worker" "$after/agent-worker" nonoka_agent_worker_stale_runs_failed_total)"
    aw_failures="$(metric_triplet "$before/agent-worker" "$after/agent-worker" nonoka_agent_run_failures_total)"
  fi

  jq -n \
    --argjson captured_gateway "$captured_gateway" \
    --argjson captured_msgworker "$captured_msgworker" \
    --argjson captured_agent "$captured_agent" \
    --argjson gw_published "$gw_published" \
    --argjson gw_pushed "$gw_pushed" \
    --argjson gw_push_dropped "$gw_push_dropped" \
    --argjson gw_control_dropped "$gw_control_dropped" \
    --argjson gw_receipt_dropped "$gw_receipt_dropped" \
    --argjson gw_shutdown "$gw_shutdown" \
    --argjson mw_consumed "$mw_consumed" \
    --argjson mw_processed "$mw_processed" \
    --argjson mw_push_attempts "$mw_push_attempts" \
    --argjson mw_push_failed "$mw_push_failed" \
    --argjson mw_push_dropped "$mw_push_dropped" \
    --argjson mw_dlq "$mw_dlq" \
    --argjson aw_runs "$aw_runs" \
    --argjson aw_dispatch "$aw_dispatch" \
    --argjson aw_stale_requeued "$aw_stale_requeued" \
    --argjson aw_stale_failed "$aw_stale_failed" \
    --argjson aw_failures "$aw_failures" \
    '{
      captured: {gateway:$captured_gateway,msgworker:$captured_msgworker,agent_worker:$captured_agent},
      gateway: {
        messages_published_total:$gw_published,
        messages_pushed_total:$gw_pushed,
        push_dropped_total:$gw_push_dropped,
        control_dropped_total:$gw_control_dropped,
        receipt_dropped_total:$gw_receipt_dropped,
        shutdown_timeout_total:$gw_shutdown
      },
      msgworker: {
        messages_consumed_total:$mw_consumed,
        messages_processed_total:$mw_processed,
        push_attempts_total:$mw_push_attempts,
        push_failed_total:$mw_push_failed,
        push_dropped_total:$mw_push_dropped,
        kafka_dlq_total:$mw_dlq
      },
      agent_worker: {
        runs_total:$aw_runs,
        dispatch_total:$aw_dispatch,
        stale_runs_requeued_total:$aw_stale_requeued,
        stale_runs_failed_total:$aw_stale_failed,
        run_failures_total:$aw_failures
      }
    }' >"$dir/metrics.json"
}

reset_gates() {
  BENCH_GATE_NAMES=()
  BENCH_GATE_STATUSES=()
  BENCH_GATE_DETAILS=()
}

add_gate() {
  local name="$1" status="$2" detail="${3:-}"
  BENCH_GATE_NAMES+=("$name")
  BENCH_GATE_STATUSES+=("$status")
  BENCH_GATE_DETAILS+=("$detail")
  if [[ "$status" == "fail" ]]; then
    warn "[$SCENARIO_NAME] gate failed: $name: $detail"
  elif [[ "$status" == "saturated" ]]; then
    warn "[$SCENARIO_NAME] gate saturated: $name: $detail"
  elif [[ "$status" == "skip" ]]; then
    warn "[$SCENARIO_NAME] gate skipped: $name: $detail"
  fi
}

gates_json() {
  local file i
  file="$(mktemp "${TMPDIR:-/tmp}/nonoka-bench-gates.XXXXXX")"
  : >"$file"
  for ((i = 0; i < ${#BENCH_GATE_NAMES[@]}; i++)); do
    jq -nc --arg name "${BENCH_GATE_NAMES[$i]}" \
      --arg status "${BENCH_GATE_STATUSES[$i]}" \
      --arg detail "${BENCH_GATE_DETAILS[$i]}" \
      '{name:$name,status:$status,detail:$detail}' >>"$file"
  done
  jq -s . "$file"
  rm -f "$file"
}

failures_json() {
  local file i
  file="$(mktemp "${TMPDIR:-/tmp}/nonoka-bench-failures.XXXXXX")"
  : >"$file"
  for ((i = 0; i < ${#BENCH_GATE_NAMES[@]}; i++)); do
    if [[ "${BENCH_GATE_STATUSES[$i]}" == "fail" ]]; then
      jq -nc --arg failure "${BENCH_GATE_NAMES[$i]}: ${BENCH_GATE_DETAILS[$i]}" '$failure' >>"$file"
    fi
  done
  jq -s . "$file"
  rm -f "$file"
}

scenario_status_from_gates() {
  local i has_skip=0 has_saturated=0
  for ((i = 0; i < ${#BENCH_GATE_STATUSES[@]}; i++)); do
    case "${BENCH_GATE_STATUSES[$i]}" in
      fail) echo "fail"; return 0 ;;
      saturated) has_saturated=1 ;;
      skip) has_skip=1 ;;
    esac
  done
  if (( has_saturated == 1 )); then
    echo "saturated"
    return 0
  fi
  if (( has_skip == 1 )); then
    echo "incomplete"
    return 0
  fi
  echo "pass"
}

kafka_gate() {
  local kind="$1"
  if [[ "$KAFKA_OK" != "1" ]]; then
    add_gate "kafka_im_group_stable_lag_zero" "skip" "Kafka pod/CLI could not be discovered"
    if [[ "$kind" == "agent" ]]; then
      add_gate "kafka_agent_group_stable_lag_zero" "skip" "Kafka pod/CLI could not be discovered"
    fi
    return 0
  fi
  if [[ "$KAFKA_IM_AFTER_STATE" == "Stable" && "$KAFKA_IM_AFTER_LAG" == "0" ]]; then
    add_gate "kafka_im_group_stable_lag_zero" "pass" \
      "group=$KAFKA_GROUP state=$KAFKA_IM_AFTER_STATE lag=$KAFKA_IM_AFTER_LAG"
  else
    add_gate "kafka_im_group_stable_lag_zero" "fail" \
      "group=$KAFKA_GROUP state=$KAFKA_IM_AFTER_STATE lag=$KAFKA_IM_AFTER_LAG"
  fi
  if [[ "$kind" == "agent" ]]; then
    if [[ "$KAFKA_AGENT_AFTER_STATE" == "Stable" && "$KAFKA_AGENT_AFTER_LAG" == "0" ]]; then
      add_gate "kafka_agent_group_stable_lag_zero" "pass" \
        "group=$AGENT_EVENTS_GROUP state=$KAFKA_AGENT_AFTER_STATE lag=$KAFKA_AGENT_AFTER_LAG"
    else
      add_gate "kafka_agent_group_stable_lag_zero" "fail" \
        "group=$AGENT_EVENTS_GROUP state=$KAFKA_AGENT_AFTER_STATE lag=$KAFKA_AGENT_AFTER_LAG"
    fi
  fi
}

dlq_delta_value() {
  local before="$1" after="$2"
  if is_uint "$before" && is_uint "$after"; then
    echo $((after - before))
  else
    echo "unknown"
  fi
}

metrics_gate() {
  local kind="$1" metrics_file="$2" missing="" components="gateway/msgworker"
  jq -e '.captured.gateway == true
    and .gateway.messages_published_total.before.present == true
    and .gateway.messages_published_total.after.present == true' \
    "$metrics_file" >/dev/null 2>&1 || missing="$missing gateway"
  jq -e '.captured.msgworker == true
    and .msgworker.messages_consumed_total.before.present == true
    and .msgworker.messages_consumed_total.after.present == true' \
    "$metrics_file" >/dev/null 2>&1 || missing="$missing msgworker"
  if [[ "$kind" == "agent" ]]; then
    components="gateway/msgworker/agent-worker"
    jq -e '.captured.agent_worker == true
      and .agent_worker.runs_total.after.present == true' \
      "$metrics_file" >/dev/null 2>&1 || missing="$missing agent-worker"
  fi
  if [[ -z "$missing" ]]; then
    add_gate "component_metrics" "pass" "$components /metrics captured before and after with core counters"
  else
    add_gate "component_metrics" "skip" "missing before+after /metrics or core counters for:${missing}"
  fi
}

top_gate() {
  if [[ "$TOP_SCENARIO_OK" == "1" ]]; then
    add_gate "kubectl_top" "pass" "kubectl top pods/nodes captured before and after"
  else
    add_gate "kubectl_top" "skip" "kubectl top pods/nodes was unavailable; see top/*.err"
  fi
}

resource_gate() {
  local dir="$1"
  local file="$dir/resources.json" status reason detail
  if [[ ! -s "$file" ]]; then
    add_gate "resource_evidence" "skip" \
      "no cAdvisor resource summary was written; see cgroup/availability.log"
    return 0
  fi
  status="$(jq -r '.status // "skip"' "$file" 2>/dev/null || echo skip)"
  reason="$(jq -r '.reason // ""' "$file" 2>/dev/null || true)"
  if [[ "$status" == "pass" ]]; then
    detail="$(jq -r '
      (.captured_components // []) as $components
      | ([.components | to_entries[]?
          | .key + "="
            + (if .value.cpu_actual_pct_of_limit_max == null then "n/a"
               else ((.value.cpu_actual_pct_of_limit_max * 10 | round) / 10 | tostring) + "%" end)
            + "/throttle="
            + (if .value.cpu_throttled_ratio_max == null then "n/a"
               else ((.value.cpu_throttled_ratio_max * 1000 | round) / 10 | tostring) + "%" end)
         ] | join(" ")) as $summary
      | "cAdvisor captured for " + ($components | join(","))
        + (if $summary == "" then "" else " (" + $summary + ")" end)
        + "; throttling is evidence, not a failure"
    ' "$file" 2>/dev/null || echo "cAdvisor resource evidence captured")"
    add_gate "resource_evidence" "pass" "$detail"
  else
    add_gate "resource_evidence" "skip" "${reason:-cAdvisor evidence unavailable}"
  fi
}

dlq_gate() {
  local im_delta agent_delta
  if ! is_uint "$DLQ_IM_BEFORE" || ! is_uint "$DLQ_IM_AFTER" || \
    ! is_uint "$DLQ_AGENT_BEFORE" || ! is_uint "$DLQ_AGENT_AFTER"; then
    add_gate "dlq_unchanged" "skip" \
      "im=${DLQ_IM_BEFORE}->${DLQ_IM_AFTER} agent=${DLQ_AGENT_BEFORE}->${DLQ_AGENT_AFTER} (Kafka offsets unavailable)"
    return 0
  fi
  im_delta="$(dlq_delta_value "$DLQ_IM_BEFORE" "$DLQ_IM_AFTER")"
  agent_delta="$(dlq_delta_value "$DLQ_AGENT_BEFORE" "$DLQ_AGENT_AFTER")"
  if [[ "$im_delta" == "0" && "$agent_delta" == "0" ]]; then
    add_gate "dlq_unchanged" "pass" \
      "im delta=0 agent delta=0 (${DLQ_IM_BEFORE}->${DLQ_IM_AFTER}, ${DLQ_AGENT_BEFORE}->${DLQ_AGENT_AFTER})"
  else
    add_gate "dlq_unchanged" "fail" \
      "im delta=$im_delta agent delta=$agent_delta (${DLQ_IM_BEFORE}->${DLQ_IM_AFTER}, ${DLQ_AGENT_BEFORE}->${DLQ_AGENT_AFTER})"
  fi
}

evaluate_offered_load_gate() {
  local report="$1" expected sent deficit pct reported detail
  expected="$(jq -r '.expected_sends // empty' "$report" 2>/dev/null || true)"
  if ! is_uint "$expected" || (( expected == 0 )); then
    add_gate "offered_load_delivered" "skip" \
      "expected_sends is missing or zero; cannot verify that offered load was delivered"
    return 0
  fi

  sent="$(jq -r '.total_sent // 0' "$report" 2>/dev/null || echo 0)"
  is_uint "$sent" || sent=0
  deficit=$((expected - sent))
  (( deficit >= 0 )) || deficit=0
  pct="$(awk -v e="$expected" -v s="$sent" 'BEGIN { d = e - s; if (d < 0) d = 0; printf "%.2f", d * 100 / e }')"
  reported="$(jq -r '.sent_deficit_pct // empty' "$report" 2>/dev/null || true)"
  detail="offered=$expected sent=$sent deficit=$deficit (${pct}%) max=${SC_DEFICIT_PCT}% mode=$BENCH_MODE"
  if is_number "$reported"; then
    detail="$detail report_deficit_pct=$reported"
  fi

  if awk -v p="$pct" -v max="$SC_DEFICIT_PCT" 'BEGIN { exit !(p <= max) }'; then
    add_gate "offered_load_delivered" "pass" "$detail"
  elif [[ "$BENCH_MODE" == "stress" ]]; then
    add_gate "offered_load_delivered" "saturated" \
      "$detail; saturated means the run did not deliver the offered load"
  else
    add_gate "offered_load_delivered" "fail" "$detail; exceeds the sustainable threshold"
  fi
}

evaluate_load_gates() {
  local kind="$1" report="$2"
  local sent acked ack_pct send_failures connect_failures auth_failures reconnects
  sent="$(jq -r '.total_sent // 0' "$report" 2>/dev/null || echo 0)"
  acked="$(jq -r '.total_acked // 0' "$report" 2>/dev/null || echo 0)"
  send_failures="$(jq -r '.send_failures // 0' "$report" 2>/dev/null || echo 0)"
  connect_failures="$(jq -r '.connect_failures // 0' "$report" 2>/dev/null || echo 0)"
  auth_failures="$(jq -r '.auth_failures // 0' "$report" 2>/dev/null || echo 0)"
  reconnects="$(jq -r '.reconnects // 0' "$report" 2>/dev/null || echo 0)"

  if is_uint "$sent" && (( sent > 0 )); then
    add_gate "sends_completed" "pass" "total_sent=$sent"
  else
    add_gate "sends_completed" "fail" "total_sent=$sent (want > 0)"
    sent=0
  fi

  evaluate_offered_load_gate "$report"

  if is_uint "$acked" && is_uint "$sent" && (( sent > 0 )); then
    ack_pct="$(awk -v a="$acked" -v s="$sent" 'BEGIN { printf "%.2f", a * 100 / s }')"
    if awk -v p="$ack_pct" -v m="$ACK_RATIO_MIN" 'BEGIN { exit !(p >= m) }'; then
      add_gate "publish_ack_ratio" "pass" "acked=$acked sent=$sent ratio=${ack_pct}% min=${ACK_RATIO_MIN}%"
    else
      add_gate "publish_ack_ratio" "fail" "acked=$acked sent=$sent ratio=${ack_pct}% min=${ACK_RATIO_MIN}%"
    fi
  else
    add_gate "publish_ack_ratio" "fail" "acked=$acked sent=$sent (cannot compute ACK ratio)"
  fi

  if is_uint "$send_failures" && is_uint "$connect_failures" && is_uint "$auth_failures"; then
    if (( send_failures + connect_failures + auth_failures <= FAILURES_MAX )); then
      add_gate "client_failures" "pass" \
        "send=$send_failures connect=$connect_failures auth=$auth_failures max=$FAILURES_MAX"
    else
      add_gate "client_failures" "fail" \
        "send=$send_failures connect=$connect_failures auth=$auth_failures max=$FAILURES_MAX"
    fi
  else
    add_gate "client_failures" "fail" \
      "send=$send_failures connect=$connect_failures auth=$auth_failures (non-numeric)"
  fi

  if [[ "$kind" == "reconnect" ]]; then
    if is_uint "$reconnects" && (( reconnects > 0 )); then
      add_gate "reconnects_positive" "pass" "reconnects=$reconnects"
    else
      add_gate "reconnects_positive" "fail" "reconnects=$reconnects (want > 0)"
    fi
  fi
}

wait_agent_queue_idle() {
  local deadline=$((SECONDS + AGENT_QUEUE_TIMEOUT)) count
  AGENT_QUEUE_IDLE=0
  AGENT_QUEUE_LAST="unknown"
  if [[ "$POSTGRES_OK" != "1" ]]; then
    return 0
  fi
  info "waiting for agent_runs to drain (timeout ${AGENT_QUEUE_TIMEOUT}s)"
  while :; do
    count="$(pg_query "SELECT count(*) FROM agent_runs WHERE status IN ('queued','running','waiting_approval');" 2>/dev/null || echo unknown)"
    AGENT_QUEUE_LAST="$count"
    if [[ "$count" == "0" ]]; then
      AGENT_QUEUE_IDLE=1
      return 0
    fi
    if (( SECONDS >= deadline )); then
      warn "agent_runs did not drain within ${AGENT_QUEUE_TIMEOUT}s (last active count=$AGENT_QUEUE_LAST)"
      return 1
    fi
    sleep 3
  done
}

evaluate_agent_gates() {
  local report="$1"
  local sent completed failed cancelled timedout pending send_errors connect_errors
  sent="$(jq -r '.sent // 0' "$report" 2>/dev/null || echo 0)"
  completed="$(jq -r '.runs_completed // 0' "$report" 2>/dev/null || echo 0)"
  failed="$(jq -r '.runs_failed // 0' "$report" 2>/dev/null || echo 0)"
  cancelled="$(jq -r '.runs_cancelled // 0' "$report" 2>/dev/null || echo 0)"
  timedout="$(jq -r '.timed_out // 0' "$report" 2>/dev/null || echo 0)"
  pending="$(jq -r '.pending_at_end // 0' "$report" 2>/dev/null || echo 0)"
  send_errors="$(jq -r '.send_errors // 0' "$report" 2>/dev/null || echo 0)"
  connect_errors="$(jq -r '.connect_errors // 0' "$report" 2>/dev/null || echo 0)"

  if is_uint "$completed" && (( completed > 0 )); then
    add_gate "agent_runs_completed" "pass" "runs_completed=$completed"
  else
    add_gate "agent_runs_completed" "fail" "runs_completed=$completed (want > 0)"
  fi

  if is_uint "$sent" && is_uint "$completed" && is_uint "$failed" && \
    is_uint "$cancelled" && is_uint "$timedout"; then
    local accounted=$((completed + failed + cancelled + timedout))
    if (( accounted == sent )); then
      add_gate "agent_terminal_accounting" "pass" \
        "sent=$sent completed=$completed failed=$failed cancelled=$cancelled timed_out=$timedout accounted=$accounted"
    else
      add_gate "agent_terminal_accounting" "fail" \
        "sent=$sent completed=$completed failed=$failed cancelled=$cancelled timed_out=$timedout accounted=$accounted"
    fi
  else
    add_gate "agent_terminal_accounting" "fail" \
      "sent=$sent completed=$completed failed=$failed cancelled=$cancelled timed_out=$timedout (non-numeric)"
  fi

  if is_uint "$send_errors" && is_uint "$connect_errors"; then
    if (( send_errors + connect_errors <= AGENT_FAILURES_MAX )); then
      add_gate "agent_client_failures" "pass" \
        "send_errors=$send_errors connect_errors=$connect_errors max=$AGENT_FAILURES_MAX"
    else
      add_gate "agent_client_failures" "fail" \
        "send_errors=$send_errors connect_errors=$connect_errors max=$AGENT_FAILURES_MAX"
    fi
  else
    add_gate "agent_client_failures" "fail" \
      "send_errors=$send_errors connect_errors=$connect_errors (non-numeric)"
  fi

  if [[ "$POSTGRES_OK" != "1" ]]; then
    add_gate "agent_queue_idle" "skip" "PostgreSQL pod not discovered; cannot read agent_runs"
  elif [[ "$AGENT_QUEUE_IDLE" == "1" ]]; then
    add_gate "agent_queue_idle" "pass" "active agent_runs=0"
  elif is_uint "$AGENT_QUEUE_LAST"; then
    add_gate "agent_queue_idle" "fail" \
      "agent_runs did not drain within ${AGENT_QUEUE_TIMEOUT}s (last active count=$AGENT_QUEUE_LAST, pending_at_end=$pending)"
  else
    add_gate "agent_queue_idle" "skip" \
      "could not query agent_runs (last result=$AGENT_QUEUE_LAST, pending_at_end=$pending)"
  fi

  if [[ "$MONGO_OK" != "1" ]]; then
    add_gate "agent_no_duplicate_replies" "skip" "MongoDB pod not discovered; cannot query duplicate reply documents"
  else
    local dups duplicates messages inboxes
    dups="$(mongo_duplicate_replies "$MONGO_DB" "$AGENT_MEASURE_STARTED_ISO" 2>/dev/null || echo "unknown")"
    if [[ "$dups" =~ ^([0-9]+):([0-9]+)$ ]]; then
      messages="${BASH_REMATCH[1]}"
      inboxes="${BASH_REMATCH[2]}"
    else
      messages="$(printf '%s' "$dups" | awk '{print $1}')"
      inboxes="$(printf '%s' "$dups" | awk '{print $2}')"
    fi
    if is_uint "$messages" && is_uint "$inboxes"; then
      duplicates=$((messages + inboxes))
      AGENT_DUPLICATE_TOTAL="$duplicates"
      if (( duplicates == 0 )); then
        add_gate "agent_no_duplicate_replies" "pass" \
          "duplicate message rows=$messages inbox rows=$inboxes since=$AGENT_MEASURE_STARTED_ISO"
      else
        add_gate "agent_no_duplicate_replies" "fail" \
          "duplicate message rows=$messages inbox rows=$inboxes since=$AGENT_MEASURE_STARTED_ISO"
      fi
    else
      AGENT_DUPLICATE_TOTAL="unknown"
      add_gate "agent_no_duplicate_replies" "skip" \
        "could not parse duplicate-reply query result: $dups"
    fi
  fi
}

run_sdk_scenario() {
  local dir="$1" tokens="$2"
  RAW_LOAD_REPORT="$dir/loadtest.json"
  local -a args=(
    -mode "$SC_MODE"
    -users "$SC_USERS"
    -msg-rate "$SC_RATE"
    -msg-size "$MSG_SIZE"
    -warmup "$SC_WARMUP"
    -duration "$SC_DURATION"
    -cooldown "$SC_COOLDOWN"
    -setup-concurrency "$SETUP_CONCURRENCY"
    -base-url "$BASE_URL"
    -gateways "$WS_URL"
    -tokens-file "$tokens"
    -out "$RAW_LOAD_REPORT"
  )
  if [[ "$SC_KIND" == "reconnect" ]]; then
    args+=(-reconnect-every "$SC_RECONNECT_EVERY" -reconnect-users "$SC_RECONNECT_USERS")
  fi
  if [[ "$SC_MODE" == "sdk" && "$SDK_PIPELINE" == "1" ]]; then
    args+=(-sdk-pipeline)
    if (( SDK_INFLIGHT > 0 )); then
      args+=(-sdk-inflight "$SDK_INFLIGHT")
    fi
  fi
  info "starting $SCENARIO_NAME: mode=$SC_MODE users=$SC_USERS rate=$SC_RATE duration=$SC_DURATION warmup=$SC_WARMUP cooldown=$SC_COOLDOWN sdk_pipeline=$SDK_PIPELINE sdk_inflight=$SDK_INFLIGHT"
  LOAD_RUN_STARTED_ISO="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  "$LOADTEST_BIN" "${args[@]}" >"$dir/loadtest.log" 2>&1 || {
    tail -n 80 "$dir/loadtest.log" >&2 || true
    return 1
  }
  [[ -s "$RAW_LOAD_REPORT" ]] || return 1
  jq -e . >/dev/null 2>&1 <"$RAW_LOAD_REPORT" || return 1
}

run_group_scenario() {
  local dir="$1" tokens="$2" topic="$3"
  local shard_dir="$dir/group" i pid rc=0
  mkdir -p "$shard_dir"
  RAW_LOAD_REPORT="$shard_dir/aggregate.json"
  local ack_flag="false"
  if [[ "$(normalize_ack_flag "$SC_AUTO_ACK")" == "1" ]]; then
    ack_flag="true"
  fi

  info "starting $SCENARIO_NAME: group users=$SC_USERS rate=$SC_RATE duration=$SC_DURATION warmup=$SC_WARMUP cooldown=$SC_COOLDOWN shards=$SC_SHARDS auto_ack=$ack_flag"
  LOAD_RUN_STARTED_ISO="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  BENCH_LOAD_PIDS=()
  for ((i = 0; i < SC_SHARDS; i++)); do
    "$LOADTEST_BIN" \
      -mode raw \
      -chat-mode group \
      -users "$SC_USERS" \
      -shard-index "$i" \
      -shard-count "$SC_SHARDS" \
      -group-topic "$topic" \
      -tokens-file "$tokens" \
      -base-url "$BASE_URL" \
      -gateways "$WS_URL" \
      -msg-rate "$SC_RATE" \
      -msg-size "$MSG_SIZE" \
      -duration "$SC_DURATION" \
      -warmup "$SC_WARMUP" \
      -cooldown "$SC_COOLDOWN" \
      -setup-concurrency "$SHARD_CONCURRENCY" \
      -smooth=true \
      -auto-ack="$ack_flag" \
      -out "$shard_dir/shard-$i.json" \
      >"$shard_dir/shard-$i.log" 2>&1 &
    BENCH_LOAD_PIDS+=("$!")
  done
  for pid in "${BENCH_LOAD_PIDS[@]}"; do
    if ! wait "$pid"; then
      rc=1
    fi
  done
  BENCH_LOAD_PIDS=()
  if (( rc != 0 )); then
    tail -n 60 "$shard_dir"/shard-*.log >&2 || true
    return 1
  fi

  local files=()
  for ((i = 0; i < SC_SHARDS; i++)); do
    [[ -s "$shard_dir/shard-$i.json" ]] || return 1
    files+=("$shard_dir/shard-$i.json")
  done
  jq -s --arg scenario "$SCENARIO_NAME" '
    def sumfield($k): map(.[$k] // 0) | add;
    def agg_lat($k):
      [ .[] | select((.[$k].count // 0) > 0) ] as $xs
      | ($xs | map(.[$k].count) | add // 0) as $n
      | if $n == 0 then
          {count:0, mean_ms:0, p50_max_across_shards_ms:0,
           p95_max_across_shards_ms:0, p99_max_across_shards_ms:0,
           max_max_across_shards_ms:0}
        else
          ($xs | map(.[$k].mean_ms * .[$k].count) | add) as $weighted
          | {
            count:$n,
            mean_ms:(($weighted / $n * 1000 | round) / 1000),
            p50_max_across_shards_ms:($xs | map(.[$k].p50_ms) | max),
            p95_max_across_shards_ms:($xs | map(.[$k].p95_ms) | max),
            p99_max_across_shards_ms:($xs | map(.[$k].p99_ms) | max),
            max_max_across_shards_ms:($xs | map(.[$k].max_ms) | max)
          }
        end;
    (sumfield("expected_sends")) as $expected
    | (sumfield("total_sent")) as $sent
    | (sumfield("total_acked")) as $acked
    | (sumfield("total_receipts")) as $receipts
    | (sumfield("total_pushed")) as $pushed
    | (map(.duration_sec // 0) | max) as $duration
    | {
        scenario:$scenario,
        chat_mode:"group",
        mode:"raw",
        shards:length,
        total_users:(map(.total_users // 0) | max),
        assigned_users:sumfield("assigned_users"),
        active_users:sumfield("active_users"),
        duration_sec:$duration,
        msg_rate_per_user:(.[0].msg_rate_per_user // 0),
        smooth:(map(.smooth // false) | all),
        expected_sends:$expected,
        total_sent:$sent,
        total_acked:$acked,
        total_receipts:$receipts,
        total_pushed:$pushed,
        reconnects:0,
        send_failures:sumfield("send_failures"),
        connect_failures:sumfield("connect_failures"),
        auth_failures:sumfield("auth_failures"),
        skipped_ticks:sumfield("skipped_ticks"),
        sent_deficit:($expected - $sent),
        sent_deficit_pct:(if $expected > 0 then (((($expected - $sent) / $expected) * 100) * 1000 | round) / 1000 else 0 end),
        ack_ratio_pct:(if $sent > 0 then ((($acked / $sent) * 100) * 1000 | round) / 1000 else 0 end),
        receipt_ratio_pct:(if $sent > 0 then ((($receipts / $sent) * 100) * 1000 | round) / 1000 else 0 end),
        effective_send_rate:(if $duration > 0 then (($sent / $duration) * 1000 | round) / 1000 else 0 end),
        ack_latency_ms:agg_lat("ack_latency_ms"),
        push_latency_ms:agg_lat("push_latency_ms"),
        receipt_latency_ms:agg_lat("receipt_latency_ms"),
        scheduler_lag_ms:agg_lat("scheduler_lag_ms"),
        push_counting_scope:"originated_client_msg_ids",
        notes:[
          "Latency means are weighted by sample count across shards.",
          "p50/p95/p99 are the maximum shard values (conservative upper bounds).",
          "Client push counters only cover each process own client_msg_ids; use gateway /metrics for total fan-out."
        ]
      }
  ' "${files[@]}" >"$RAW_LOAD_REPORT"
  return 0
}

run_agent_scenario() {
  local dir="$1"
  RAW_LOAD_REPORT="$dir/agent-load.json"
  info "starting $SCENARIO_NAME: agent users=$SC_USERS rate=$SC_RATE duration=$SC_DURATION warmup=$SC_WARMUP cooldown=$SC_COOLDOWN"
  LOAD_RUN_STARTED_ISO="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  "$AGENT_LOAD_BIN" \
    -users "$SC_USERS" \
    -hot-agents "$AGENT_HOT_AGENTS" \
    -rate "$SC_RATE" \
    -duration "$SC_DURATION" \
    -warmup "$SC_WARMUP" \
    -cooldown "$SC_COOLDOWN" \
    -base-url "$BASE_URL" \
    -gateways "$WS_URL" \
    -state-file "$AGENT_STATE_FILE" \
    -setup-concurrency "$SETUP_CONCURRENCY" \
    -out "$RAW_LOAD_REPORT" \
    >"$dir/agent-load.log" 2>&1 || {
      tail -n 80 "$dir/agent-load.log" >&2 || true
      return 1
    }
  [[ -s "$RAW_LOAD_REPORT" ]] || return 1
  jq -e . >/dev/null 2>&1 <"$RAW_LOAD_REPORT" || return 1
  AGENT_MEASURE_STARTED_ISO="$(jq -r '.timestamps.measured_started_at // empty' "$RAW_LOAD_REPORT" 2>/dev/null || true)"
  [[ -n "$AGENT_MEASURE_STARTED_ISO" ]] || AGENT_MEASURE_STARTED_ISO="$LOAD_RUN_STARTED_ISO"
  return 0
}

scenario_load_json() {
  local dir="$1"
  if [[ -s "$RAW_LOAD_REPORT" ]]; then
    printf '%s' "$RAW_LOAD_REPORT"
  else
    printf '%s' "$dir/loadtest.json"
  fi
}

headline_json() {
  local kind="$1" report="$2"
  local users=0 sent=0 acked="" ack_pct="" p50=0 p95=0 p99=0 reconnects="" runs=""
  local expected="" deficit_pct="" sdk_pipeline=false sdk_inflight=0
  local duplicate_replies=""
  local kafka_summary dlq_delta
  if [[ "$kind" == "agent" ]]; then
    users="$(jq -r '.users // 0' "$report" 2>/dev/null || echo 0)"
    sent="$(jq -r '.sent // 0' "$report" 2>/dev/null || echo 0)"
    runs="$(jq -r '.runs_completed // 0' "$report" 2>/dev/null || echo 0)"
    duplicate_replies="$AGENT_DUPLICATE_TOTAL"
    p50="$(jq -r '.latency_ms.p50 // 0' "$report" 2>/dev/null || echo 0)"
    p95="$(jq -r '.latency_ms.p95 // 0' "$report" 2>/dev/null || echo 0)"
    p99="$(jq -r '.latency_ms.p99 // 0' "$report" 2>/dev/null || echo 0)"
  else
    users="$(jq -r '.active_users // 0' "$report" 2>/dev/null || echo 0)"
    sent="$(jq -r '.total_sent // 0' "$report" 2>/dev/null || echo 0)"
    acked="$(jq -r '.total_acked // 0' "$report" 2>/dev/null || echo 0)"
    ack_pct="$(jq -r '.ack_ratio_pct // (if (.total_sent // 0) > 0 then ((.total_acked // 0) * 100 / .total_sent) else 0 end)' "$report" 2>/dev/null || echo 0)"
    expected="$(jq -r '.expected_sends // empty' "$report" 2>/dev/null || true)"
    deficit_pct="$(jq -r '.sent_deficit_pct // empty' "$report" 2>/dev/null || true)"
    sdk_pipeline="$(jq -r 'if .sdk_pipeline == true then "true" else "false" end' "$report" 2>/dev/null || echo false)"
    sdk_inflight="$(jq -r '.sdk_inflight // 0' "$report" 2>/dev/null || echo 0)"
    reconnects="$(jq -r '.reconnects // 0' "$report" 2>/dev/null || echo 0)"
    if jq -e '.ack_latency_ms.p50_max_across_shards_ms' "$report" >/dev/null 2>&1; then
      p50="$(jq -r '.ack_latency_ms.p50_max_across_shards_ms // 0' "$report")"
      p95="$(jq -r '.ack_latency_ms.p95_max_across_shards_ms // 0' "$report")"
      p99="$(jq -r '.ack_latency_ms.p99_max_across_shards_ms // 0' "$report")"
    else
      p50="$(jq -r '.ack_latency_ms.p50_ms // 0' "$report" 2>/dev/null || echo 0)"
      p95="$(jq -r '.ack_latency_ms.p95_ms // 0' "$report" 2>/dev/null || echo 0)"
      p99="$(jq -r '.ack_latency_ms.p99_ms // 0' "$report" 2>/dev/null || echo 0)"
    fi
  fi

  if [[ "$KAFKA_OK" != "1" ]]; then
    kafka_summary="skipped"
  elif [[ "$kind" == "agent" ]]; then
    kafka_summary="im=${KAFKA_IM_AFTER_STATE}/${KAFKA_IM_AFTER_LAG} agent=${KAFKA_AGENT_AFTER_STATE}/${KAFKA_AGENT_AFTER_LAG}"
  else
    kafka_summary="${KAFKA_IM_AFTER_STATE}/${KAFKA_IM_AFTER_LAG}"
  fi
  dlq_delta="$(dlq_delta_value "$DLQ_IM_BEFORE" "$DLQ_IM_AFTER")"
  if [[ "$dlq_delta" != "unknown" ]]; then
    local agent_delta
    agent_delta="$(dlq_delta_value "$DLQ_AGENT_BEFORE" "$DLQ_AGENT_AFTER")"
    [[ "$agent_delta" == "unknown" ]] || dlq_delta="$dlq_delta/$agent_delta"
  fi

  jq -n \
    --argjson users "$(json_number_or_null "$users")" \
    --argjson sent "$(json_number_or_null "$sent")" \
    --argjson expected "$(json_number_or_null "$expected")" \
    --argjson deficit_pct "$(json_number_or_null "$deficit_pct")" \
    --argjson acked "$(json_number_or_null "$acked")" \
    --argjson ack_pct "$(json_number_or_null "$ack_pct")" \
    --argjson p50 "$(json_number_or_null "$p50")" \
    --argjson p95 "$(json_number_or_null "$p95")" \
    --argjson p99 "$(json_number_or_null "$p99")" \
    --argjson reconnects "$(json_number_or_null "$reconnects")" \
    --argjson runs "$(json_number_or_null "$runs")" \
    --argjson sdk_pipeline "$sdk_pipeline" \
    --argjson sdk_inflight "$(json_number_or_null "$sdk_inflight")" \
    --argjson duplicate_replies "$(json_number_or_null "$duplicate_replies")" \
    --arg kafka "$kafka_summary" \
    --arg dlq "$dlq_delta" \
    '{users:$users,sent:$sent,expected_sends:$expected,sent_deficit_pct:$deficit_pct,
      acked:$acked,ack_ratio_pct:$ack_pct,
      latency_p50_ms:$p50,latency_p95_ms:$p95,latency_p99_ms:$p99,
      reconnects:$reconnects,runs_completed:$runs,
      sdk_pipeline:$sdk_pipeline,sdk_inflight:$sdk_inflight,
      duplicate_replies:$duplicate_replies,kafka:$kafka,dlq_delta:$dlq}'
}

write_scenario_summary() {
  local dir="$1" status="$2" started="$3" finished="$4" kind="$5" report="$6"
  local config_json metrics_json kafka_json headline evidence gates failures resources_json
  resources_json='{"status":"skip","reason":"resources.json was not written","containers":[],"components":{}}'
  if [[ -s "$dir/resources.json" ]]; then
    resources_json="$(cat "$dir/resources.json")"
  fi
  config_json="$(jq -n \
    --arg kind "$kind" \
    --arg mode "$SC_MODE" \
    --argjson users "$(json_number_or_null "$SC_USERS")" \
    --argjson rate "$(json_number_or_null "$SC_RATE")" \
    --arg duration "$SC_DURATION" \
    --arg warmup "$SC_WARMUP" \
    --arg cooldown "$SC_COOLDOWN" \
    --argjson shards "$(json_number_or_null "$SC_SHARDS")" \
    --argjson auto_ack "$(json_number_or_null "$(normalize_ack_flag "$SC_AUTO_ACK")")" \
    --arg reconnect_every "$SC_RECONNECT_EVERY" \
    --argjson reconnect_users "$(json_number_or_null "$SC_RECONNECT_USERS")" \
    --argjson msg_size "$MSG_SIZE" \
    --argjson shard_concurrency "$SHARD_CONCURRENCY" \
    --argjson setup_concurrency "$SETUP_CONCURRENCY" \
    --argjson agent_hot_agents "$AGENT_HOT_AGENTS" \
    --arg bench_mode "$BENCH_MODE" \
    --argjson max_sent_deficit_pct "$(json_number_or_null "$SC_DEFICIT_PCT")" \
    --argjson sdk_pipeline "$SDK_PIPELINE" \
    --argjson sdk_inflight "$SDK_INFLIGHT" \
    '{kind:$kind,mode:$mode,users:$users,rate:$rate,duration:$duration,
      warmup:$warmup,cooldown:$cooldown,shards:$shards,auto_ack:$auto_ack,
      reconnect_every:$reconnect_every,reconnect_users:$reconnect_users,
      msg_size:$msg_size,shard_concurrency:$shard_concurrency,
      setup_concurrency:$setup_concurrency,agent_hot_agents:$agent_hot_agents,
      bench_mode:$bench_mode,max_sent_deficit_pct:$max_sent_deficit_pct,
      sdk_pipeline_enabled:(($sdk_pipeline == 1) and ($mode == "sdk")),
      sdk_inflight:(if ($sdk_pipeline == 1) and ($mode == "sdk") then $sdk_inflight else 0 end)}')"

  metrics_json="$(cat "$dir/metrics.json")"
  kafka_json="$(jq -n \
    --arg im_before_state "$KAFKA_IM_BEFORE_STATE" \
    --arg im_before_lag "$KAFKA_IM_BEFORE_LAG" \
    --arg im_after_state "$KAFKA_IM_AFTER_STATE" \
    --arg im_after_lag "$KAFKA_IM_AFTER_LAG" \
    --arg agent_before_state "$KAFKA_AGENT_BEFORE_STATE" \
    --arg agent_before_lag "$KAFKA_AGENT_BEFORE_LAG" \
    --arg agent_after_state "$KAFKA_AGENT_AFTER_STATE" \
    --arg agent_after_lag "$KAFKA_AGENT_AFTER_LAG" \
    --arg dlq_im_before "$DLQ_IM_BEFORE" \
    --arg dlq_im_after "$DLQ_IM_AFTER" \
    --arg dlq_agent_before "$DLQ_AGENT_BEFORE" \
    --arg dlq_agent_after "$DLQ_AGENT_AFTER" \
    'def num_or_null: if test("^-?[0-9]+$") then tonumber else null end;
     {im_group:{before:{state:$im_before_state,lag:($im_before_lag|num_or_null)},
                 after:{state:$im_after_state,lag:($im_after_lag|num_or_null)}},
      agent_group:{before:{state:$agent_before_state,lag:($agent_before_lag|num_or_null)},
                   after:{state:$agent_after_state,lag:($agent_after_lag|num_or_null)}},
      dlq:{im:{before:($dlq_im_before|num_or_null),after:($dlq_im_after|num_or_null)},
           agent:{before:($dlq_agent_before|num_or_null),after:($dlq_agent_after|num_or_null)}}}')"

  headline="$(headline_json "$kind" "$report")"
  local load_json
  load_json="$(cat "$report")"

  local log_path
  if [[ "$kind" == "agent" ]]; then
    log_path="${dir#"$OUT_DIR"/}/agent-load.log"
  elif [[ "$kind" == "group" ]]; then
    log_path="${dir#"$OUT_DIR"/}/group/"
  else
    log_path="${dir#"$OUT_DIR"/}/loadtest.log"
  fi
  evidence="$(jq -n \
    --arg report "${report#"$OUT_DIR"/}" \
    --arg log "$log_path" \
    --arg metrics_before "${dir#"$OUT_DIR"/}/metrics/before/" \
    --arg metrics_after "${dir#"$OUT_DIR"/}/metrics/after/" \
    --arg profiles "${dir#"$OUT_DIR"/}/metrics/profiles/" \
    --arg top "${dir#"$OUT_DIR"/}/top/" \
    --arg kafka "${dir#"$OUT_DIR"/}/kafka/" \
    --arg cgroup "${dir#"$OUT_DIR"/}/cgroup/" \
    --arg resources "${dir#"$OUT_DIR"/}/resources.json" \
    --arg environment "environment.txt" \
    '{raw_report:$report,log:$log,metrics_before:$metrics_before,metrics_after:$metrics_after,
      profiles:$profiles,top:$top,kafka:$kafka,cgroup:$cgroup,resources:$resources,
      environment:$environment}')"

  gates="$(gates_json)"
  failures="$(failures_json)"

  jq -n \
    --arg scenario "$SCENARIO_NAME" \
    --arg status "$status" \
    --arg started_at "$started" \
    --arg finished_at "$finished" \
    --argjson config "$config_json" \
    --argjson load "$load_json" \
    --argjson metrics "$metrics_json" \
    --argjson kafka "$kafka_json" \
    --argjson headline "$headline" \
    --argjson resources "$resources_json" \
    --argjson evidence "$evidence" \
    --argjson gates "$gates" \
    --argjson failures "$failures" \
    '{scenario:$scenario,status:$status,started_at:$started_at,finished_at:$finished_at,
      config:$config,load:$load,metrics:$metrics,kafka:$kafka,headline:$headline,
      resources:$resources,evidence:$evidence,gates:$gates,failures:$failures}' \
    >"$dir/summary.json"

  {
    echo "# Kubernetes benchmark scenario: $SCENARIO_NAME"
    echo
    echo "- Status: **$status**"
    echo "- Window: $started → $finished"
    echo "- Kind/mode: $kind / $SC_MODE"
    echo "- Load: users=$SC_USERS rate=$SC_RATE/s/user duration=$SC_DURATION warmup=$SC_WARMUP cooldown=$SC_COOLDOWN shards=$SC_SHARDS"
    echo "- Raw report: \`${report#"$OUT_DIR"/}\`"
    echo
    echo "## Gates"
    echo
    echo "| Gate | Result | Detail |"
    echo "| --- | --- | --- |"
    local i escaped
    for ((i = 0; i < ${#BENCH_GATE_NAMES[@]}; i++)); do
      escaped="${BENCH_GATE_DETAILS[$i]//|/\\|}"
      printf '| %s | %s | %s |\n' "${BENCH_GATE_NAMES[$i]}" \
        "$(printf '%s' "${BENCH_GATE_STATUSES[$i]}" | tr '[:lower:]' '[:upper:]')" "$escaped"
    done
    if (( ${#BENCH_GATE_NAMES[@]} == 0 )); then
      echo "| _none_ | — | no gates were evaluated |"
    fi
    echo
    echo "## Headline"
    echo
    echo '```json'
    jq . <<<"$headline"
    echo '```'
    echo
    echo "## Resource pressure"
    echo
    echo "- Status: **$(jq -r '.status // "skip"' <<<"$resources_json")**"
    echo "- Reason: $(jq -r '.reason // ""' <<<"$resources_json")"
    if jq -e '.components | length > 0' >/dev/null 2>&1 <<<"$resources_json"; then
      echo
      echo "| Component | Pods | Actual cores (sum) | CPU limit (sum) | Max util | Max throttle | Memory (sum) |"
      echo "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"
      jq -r '
        def cores: if . == null then "n/a" else ((. * 1000 | round) / 1000 | tostring) end;
        def pct: if . == null then "n/a" else (((. * 10 | round) / 10 | tostring) + "%") end;
        def ratio: if . == null then "n/a" else (((. * 1000 | round) / 10 | tostring) + "%") end;
        def mib: if . == null then "n/a" else (((. / 1048576 * 10 | round) / 10 | tostring) + " MiB") end;
        .components | to_entries[] |
        "| \(.key) | \(.value.pods_observed) | \(.value.cpu_actual_cores_sum | cores) | "
        + "\(.value.cpu_limit_cores_sum | cores) | \(.value.cpu_actual_pct_of_limit_max | pct) | "
        + "\(.value.cpu_throttled_ratio_max | ratio) | \(.value.memory_working_set_bytes_sum | mib) |"
      ' <<<"$resources_json"
      echo
      echo "CPU throttling is resource-pressure evidence, not an application regression by itself. Read it with the client percentiles, deficit and Kafka lag."
      echo
      echo "- Per-container detail: \`${dir#"$OUT_DIR"/}/resources.md\`"
    else
      echo
      echo "No cAdvisor container evidence was available; the \`resource_evidence\` gate is skipped."
    fi
    echo
    echo "## Evidence"
    echo
    echo "- Metrics: \`${dir#"$OUT_DIR"/}/metrics/{before,after}/\`"
    echo "- cAdvisor snapshots: \`${dir#"$OUT_DIR"/}/cgroup/\`"
    echo "- Resource summary: \`${dir#"$OUT_DIR"/}/resources.json\` / \`resources.md\`"
    if [[ "$PROFILE" == "1" ]]; then
      echo "- CPU profiles: \`${dir#"$OUT_DIR"/}/metrics/profiles/\` (${PROFILE_SECONDS}s)"
    fi
    echo "- kubectl top: \`${dir#"$OUT_DIR"/}/top/\`"
    echo "- Kafka snapshots: \`${dir#"$OUT_DIR"/}/kafka/\`"
    echo "- Full metrics delta: \`${dir#"$OUT_DIR"/}/metrics.json\`"
    echo
    if (( ${#BENCH_GATE_NAMES[@]} > 0 )); then
      local failed=0
      for ((i = 0; i < ${#BENCH_GATE_NAMES[@]}; i++)); do
        [[ "${BENCH_GATE_STATUSES[$i]}" == "fail" ]] && failed=1
      done
      if (( failed == 1 )); then
        echo "## Failures"
        echo
        for ((i = 0; i < ${#BENCH_GATE_NAMES[@]}; i++)); do
          if [[ "${BENCH_GATE_STATUSES[$i]}" == "fail" ]]; then
            echo "- ${BENCH_GATE_NAMES[$i]}: ${BENCH_GATE_DETAILS[$i]}"
          fi
        done
        echo
      fi
    fi
    echo "> kind runs on a single Docker host with a single Kafka broker and lab dependencies. This is a deployment regression / HA-behaviour result, not a production capacity claim."
  } >"$dir/summary.md"

  SCENARIO_SUMMARY_FILES+=("$dir/summary.json")
  info "scenario $SCENARIO_NAME: $status (${dir#"$OUT_DIR"/}/summary.md)"
}

run_scenario() {
  local name="$1"
  SCENARIO_NAME="$name"
  read_scenario "$name"
  local kind="$SC_KIND"
  local dir="$OUT_DIR/$name"
  local started finished status report tokens="" topic=""
  started="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  reset_gates
  RAW_LOAD_REPORT=""
  AGENT_MEASURE_STARTED_ISO=""
  AGENT_QUEUE_IDLE=0
  AGENT_QUEUE_LAST="unknown"
  AGENT_DUPLICATE_TOTAL="unknown"
  TOP_SCENARIO_OK=1
  CGROUP_BEFORE_OK=0
  CGROUP_AFTER_OK=0
  CGROUP_WINDOW_START=""
  CGROUP_WINDOW_END=""
  PROFILE_PIDS=()

  mkdir -p "$dir"

  if [[ "$kind" != "agent" ]]; then
    tokens="$dir/tokens.csv"
    trim_tokens "$TOKENS_FILE" "$tokens" "$SC_USERS"
    local have
    have="$(count_tokens "$tokens")"
    (( have >= SC_USERS )) || fail "$name: only $have tokens available (need $SC_USERS)"
    if [[ "$kind" == "group" ]]; then
      topic="$(ensure_group_topic "$name" "$tokens")"
      [[ -n "$topic" ]] || fail "$name: empty group topic"
      printf '%s\n' "$topic" >"$dir/group-topic.txt"
    fi
  fi

  capture_kafka_before "$dir" "$kind"
  capture_top "$dir" before
  capture_metrics_pair "$dir" "$kind" before
  if [[ "$CAPTURE_CGROUP" == "1" ]]; then
    capture_cgroup_phase "$dir" before || true
    if [[ -s "$dir/cgroup/availability.log" ]] && \
      grep -Eq '^before .*OK ' "$dir/cgroup/availability.log" 2>/dev/null; then
      CGROUP_BEFORE_OK=1
    fi
  else
    write_skip_resources "$dir" "CAPTURE_CGROUP=0"
  fi

  CGROUP_WINDOW_START="$(date +%s)"
  start_profiles "$dir"

  local load_ok=1
  case "$kind" in
    group)
      run_group_scenario "$dir" "$tokens" "$topic" || load_ok=0
      ;;
    agent)
      run_agent_scenario "$dir" || load_ok=0
      ;;
    *)
      run_sdk_scenario "$dir" "$tokens" || load_ok=0
      ;;
  esac
  stop_profiles "$dir"
  CGROUP_WINDOW_END="$(date +%s)"
  if [[ "$CAPTURE_CGROUP" == "1" ]]; then
    capture_cgroup_phase "$dir" after || true
    if [[ -s "$dir/cgroup/availability.log" ]] && \
      grep -Eq '^after .*OK ' "$dir/cgroup/availability.log" 2>/dev/null; then
      CGROUP_AFTER_OK=1
    fi
    write_cgroup_window "$dir"
    summarize_cgroup "$dir" "$kind"
  fi

  if (( load_ok == 0 )); then
    add_gate "load_generator" "fail" "load generator failed; see ${dir#"$OUT_DIR"/}/ (loadtest.log, group/shard-*.log or agent-load.log)"
  else
    add_gate "load_generator" "pass" "load generator exited 0 and wrote a JSON report"
    report="$(scenario_load_json "$dir")"
    if [[ ! -s "$report" ]]; then
      add_gate "load_report" "fail" "JSON report is missing or empty"
    else
      add_gate "load_report" "pass" "raw report=${report#"$OUT_DIR"/}"
    fi
  fi

  capture_metrics_pair "$dir" "$kind" after
  capture_top "$dir" after

  if [[ "$kind" == "agent" && "$load_ok" == "1" && -s "$RAW_LOAD_REPORT" ]]; then
    wait_agent_queue_idle || true
  fi

  if (( load_ok == 1 )); then
    capture_kafka_after "$dir" "$kind"
  else
    echo "load generator failed; Kafka after snapshot skipped" >"$dir/kafka/${KAFKA_GROUP}-after.txt"
    if [[ "$kind" == "agent" ]]; then
      echo "load generator failed; Kafka after snapshot skipped" >"$dir/kafka/${AGENT_EVENTS_GROUP}-after.txt"
    fi
    echo "load generator failed; DLQ after snapshot skipped" >"$dir/kafka/dlq-after.txt"
  fi

  report="$(scenario_load_json "$dir")"
  if [[ "$kind" == "agent" ]]; then
    if [[ -s "$report" ]]; then
      evaluate_agent_gates "$report"
    else
      add_gate "agent_runs_completed" "fail" "agent report missing; cannot evaluate runs"
      add_gate "agent_no_duplicate_replies" "fail" "agent report missing; duplicate check not possible"
    fi
  elif [[ -s "$report" ]]; then
    evaluate_load_gates "$kind" "$report"
  else
    add_gate "sends_completed" "fail" "load report missing; cannot evaluate sends"
    add_gate "publish_ack_ratio" "fail" "load report missing; cannot evaluate ACK ratio"
    add_gate "client_failures" "fail" "load report missing; cannot evaluate client failures"
  fi

  if (( load_ok == 1 )); then
    kafka_gate "$kind"
    dlq_gate
  else
    add_gate "kafka_im_group_stable_lag_zero" "skip" "load generator failed before Kafka evidence was complete"
    if [[ "$kind" == "agent" ]]; then
      add_gate "kafka_agent_group_stable_lag_zero" "skip" "load generator failed before Kafka evidence was complete"
    fi
    add_gate "dlq_unchanged" "skip" "load generator failed before DLQ evidence was complete"
  fi

  write_metrics_json "$dir" "$kind"
  metrics_gate "$kind" "$dir/metrics.json"
  top_gate
  resource_gate "$dir"

  finished="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  status="$(scenario_status_from_gates)"
  if [[ -s "$report" ]]; then
    write_scenario_summary "$dir" "$status" "$started" "$finished" "$kind" "$report"
  else
    # A report is required for the normal summary. Write an explicit failure
    # record rather than fabricating load numbers.
    report="$dir/loadtest.json"
    printf '{}\n' >"$report"
    write_scenario_summary "$dir" "$status" "$started" "$finished" "$kind" "$report"
  fi

  case "$status" in
    pass) return 0 ;;
    incomplete|saturated) return 2 ;;
    *) return 1 ;;
  esac
}

write_environment() {
  local envdir="$OUT_DIR/environment"
  mkdir -p "$envdir"

  local commit dirty now host_uname host_cpus
  commit="$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
  dirty="$(git -C "$ROOT" status --porcelain 2>/dev/null | wc -l | tr -d ' ')" || dirty=0
  now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  host_uname="$(uname -srm 2>/dev/null || echo unknown)"
  host_cpus="$(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null || echo unknown)"
  git -C "$ROOT" status --porcelain >"$envdir/git-status.txt" 2>/dev/null || true
  git -C "$ROOT" rev-parse HEAD >"$envdir/git-commit.txt" 2>/dev/null || true

  kc get nodes -o json >"$envdir/nodes.json" 2>"$envdir/nodes.err" || true
  kc get nodes -o wide >"$envdir/nodes-wide.txt" 2>&1 || true
  jq -r '.items[] | [.metadata.name,
      ((.metadata.labels // {}) | to_entries
        | map(select(.key | test("nonoka.io/|node-role.kubernetes.io/|topology.kubernetes.io/|kubernetes.io/os")))
        | map(.key + "=" + .value) | join(","))] | @tsv' \
    "$envdir/nodes.json" >"$envdir/nodes.txt" 2>/dev/null || true

  local node_count ready_count cni ds_names
  node_count="$(jq '.items | length' "$envdir/nodes.json" 2>/dev/null || echo 0)"
  ready_count="$(jq '[.items[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length' "$envdir/nodes.json" 2>/dev/null || echo 0)"
  kc get daemonset -n kube-system -o json >"$envdir/kube-system-daemonsets.json" 2>"$envdir/kube-system-daemonsets.err" || true
  ds_names="$(jq -r '.items[].metadata.name' "$envdir/kube-system-daemonsets.json" 2>/dev/null | tr '\n' ' ' || true)"
  cni="unknown"
  case " $ds_names " in
    *" calico-node "*) cni="calico" ;;
    *" kindnet "*) cni="kindnet" ;;
  esac

  kc get ingress -n "$NAMESPACE" -o wide >"$envdir/ingress.txt" 2>&1 || true
  kc get ingressclass -o wide >"$envdir/ingressclasses.txt" 2>&1 || true
  kc -n traefik get deployment,service -o wide >"$envdir/traefik.txt" 2>&1 || true
  local ingress_class
  ingress_class="$(kc get ingress -n "$NAMESPACE" -o jsonpath='{.items[0].spec.ingressClassName}' 2>/dev/null || true)"
  [[ -n "$ingress_class" ]] || ingress_class="none"

  kcn get deployment -l 'app.kubernetes.io/name=nonoka-im' -o json >"$envdir/deployments.json" 2>"$envdir/deployments.err" || true
  jq -r '.items[] | .metadata.name as $d | .spec.template.spec.containers[]
    | [$d, .name, .image,
       (.resources.requests.cpu // "-"), (.resources.requests.memory // "-"),
       (.resources.limits.cpu // "-"), (.resources.limits.memory // "-")]
    | @tsv' "$envdir/deployments.json" >"$envdir/images-resources.txt" 2>/dev/null || true
  jq -r '.items[] | [.metadata.name, ((.spec.replicas // 0)|tostring), ((.status.readyReplicas // 0)|tostring)] | @tsv' \
    "$envdir/deployments.json" >"$envdir/replicas.txt" 2>/dev/null || true

  local kafka_topics=""
  local topic
  if [[ "$KAFKA_OK" == "1" ]]; then
    : >"$envdir/kafka-topics.txt"
    for topic in "$KAFKA_TOPIC" "$AGENT_EVENTS_TOPIC" "$KAFKA_DLQ_TOPIC" "$AGENT_DLQ_TOPIC"; do
      local topic_out line pcount rf
      topic_out="$(kafka_exec /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server "$KAFKA_BOOTSTRAP" --describe --topic "$topic" 2>&1 || true)"
      {
        echo "### $topic"
        printf '%s\n' "$topic_out"
        echo
      } >>"$envdir/kafka-topics.txt"
      line="$(printf '%s\n' "$topic_out" | grep -E '^Topic:' | head -n 1 || true)"
      pcount="$(printf '%s\n' "$line" | sed -n 's/.*PartitionCount: *\([0-9]*\).*/\1/p')"
      rf="$(printf '%s\n' "$line" | sed -n 's/.*ReplicationFactor: *\([0-9]*\).*/\1/p')"
      if [[ -n "$pcount" && -n "$rf" ]]; then
        kafka_topics="${kafka_topics}${topic}=p${pcount}/rf${rf} "
      else
        kafka_topics="${kafka_topics}${topic}=missing "
      fi
    done
  else
    echo "Kafka pod/CLI unavailable" >"$envdir/kafka-topics.txt"
    kafka_topics="unavailable"
  fi

  local mongo_wc="unknown"
  kcn get configmap -l 'app.kubernetes.io/name=nonoka-im' -o json >"$envdir/configmaps.json" 2>"$envdir/configmaps.err" || true
  if [[ -s "$envdir/configmaps.json" ]]; then
    mongo_wc="$(jq -r '.items[].data | to_entries[]?.value' "$envdir/configmaps.json" 2>/dev/null |
      grep -E '^[[:space:]]*write_concern:' |
      sed -E 's/^[[:space:]]*write_concern:[[:space:]]*//' |
      tr -d '"' |
      sort -u |
      tr '\n' ',' || true)"
    mongo_wc="${mongo_wc%,}"
    [[ -n "$mongo_wc" ]] || mongo_wc="unset"
  fi

  local image_lines resource_lines
  image_lines="$(awk -F'\t' '{print $1 "/" $2 ": " $3}' "$envdir/images-resources.txt" 2>/dev/null || true)"
  resource_lines="$(awk -F'\t' '{print $1 "/" $2 ": requests cpu=" $4 " mem=" $5 "; limits cpu=" $6 " mem=" $7}' "$envdir/images-resources.txt" 2>/dev/null || true)"

  {
    echo "Nonoka IM Kubernetes benchmark environment"
    echo "=========================================="
    echo "generated_at: $now"
    echo "git_commit: $commit"
    echo "git_dirty_files: $dirty"
    echo "host_uname: $host_uname"
    echo "host_cpus: $host_cpus"
    echo "cluster_name: $CLUSTER_NAME"
    echo "kube_context: $KUBE_CONTEXT"
    echo "namespace: $NAMESPACE"
    echo "release: $RELEASE"
    echo "base_url: $BASE_URL"
    echo "ws_url: $WS_URL"
    echo "bench_mode: $BENCH_MODE"
    if [[ "$MAX_SENT_DEFICIT_PCT_SET" == "0" ]]; then
      echo "max_sent_deficit_pct: $MAX_SENT_DEFICIT_PCT (reconnect-storm 25)"
    else
      echo "max_sent_deficit_pct: $MAX_SENT_DEFICIT_PCT (explicit override for every scenario)"
    fi
    echo "sdk_pipeline: $SDK_PIPELINE"
    echo "sdk_inflight: $SDK_INFLIGHT"
    echo "cgroup_evidence: $CAPTURE_CGROUP (kubelet /metrics/cadvisor via node proxy)"
    echo "cpu_profiles: $PROFILE (PROFILE_SECONDS=$PROFILE_SECONDS)"
    if [[ -n "$OBSERVABILITY_PPROF_TOKEN" ]]; then
      echo "pprof_token: present (OBSERVABILITY_PPROF_TOKEN; value not printed)"
    else
      echo "pprof_token: absent"
    fi
    echo "nodes: ${ready_count}/${node_count} Ready (minimum ${MIN_NODES})"
    echo "cni: $cni"
    echo "kube_system_daemonsets: ${ds_names:-<none>}"
    echo "ingress_class: $ingress_class"
    echo "kafka_groups: im=$KAFKA_GROUP agent=$AGENT_EVENTS_GROUP"
    echo "kafka_topics: ${kafka_topics:-unknown}"
    echo "mongo_database: $MONGO_DB"
    echo "mongo_write_concern: $mongo_wc"
    echo "kafka_brokers: not probed (the HA lab is single-broker; see docs/benchmarks/k8s-benchmark.md)"
    echo
    echo "Node labels:"
    cat "$envdir/nodes.txt" 2>/dev/null || true
    echo
    echo "Application images:"
    printf '%s\n' "${image_lines:-<none>}"
    echo
    echo "Application resource requests/limits:"
    printf '%s\n' "${resource_lines:-<none>}"
    echo
    echo "Replicas (name, desired, ready):"
    cat "$envdir/replicas.txt" 2>/dev/null || true
    echo
    echo "Raw environment files: environment/"
    echo "  git-status.txt, git-commit.txt"
    echo "  nodes.json, nodes.txt, nodes-wide.txt"
    echo "  kube-system-daemonsets.json"
    echo "  ingress.txt, ingressclasses.txt, traefik.txt"
    echo "  deployments.json, images-resources.txt, replicas.txt"
    echo "  kafka-topics.txt"
    echo "  configmaps.json"
    echo "Per-scenario evidence: cgroup/, resources.json, resources.md and optional metrics/profiles/"
    echo
    echo "This is a single-Docker-host kind lab with single-replica emptyDir"
    echo "dependencies and one Kafka broker. It is a deployment regression and"
    echo "HA-behaviour lab, not a production capacity claim."
  } >"$OUT_DIR/environment.txt"
}

write_overall_summary() {
  local status="pass" file s failures i
  for file in "${SCENARIO_SUMMARY_FILES[@]}"; do
    s="$(jq -r '.status' "$file")"
    case "$s" in
      fail) status="fail" ;;
      saturated) [[ "$status" != "fail" ]] && status="saturated" ;;
      incomplete) [[ "$status" == "pass" ]] && status="incomplete" ;;
    esac
  done

  local generated
  generated="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  jq -s \
    --arg status "$status" \
    --arg generated_at "$generated" \
    --arg cluster "$CLUSTER_NAME" \
    --arg context "$KUBE_CONTEXT" \
    --arg namespace "$NAMESPACE" \
    --arg release "$RELEASE" \
    --arg base_url "$BASE_URL" \
    --arg ws_url "$WS_URL" \
    --arg out_dir "$OUT_DIR" \
    --arg environment "environment.txt" \
    --arg scenarios_arg "${SELECTED_SCENARIOS[*]}" \
    --arg bench_mode "$BENCH_MODE" \
    --argjson max_sent_deficit_pct "$(json_number_or_null "$MAX_SENT_DEFICIT_PCT")" \
    --argjson capture_cgroup "$CAPTURE_CGROUP" \
    --argjson profile "$PROFILE" \
    '{
      scenario:"k8s-bench",
      status:$status,
      generated_at:$generated_at,
      cluster:$cluster,
      context:$context,
      namespace:$namespace,
      release:$release,
      base_url:$base_url,
      ws_url:$ws_url,
      out_dir:$out_dir,
      environment:$environment,
      bench_mode:$bench_mode,
      max_sent_deficit_pct:$max_sent_deficit_pct,
      capture_cgroup:($capture_cgroup == 1),
      cpu_profiles:($profile == 1),
      scenarios_requested:$scenarios_arg,
      resource_pressure:[
        .[] | {
          scenario:.scenario,
          status:(.resources.status // "skip"),
          reason:(.resources.reason // ""),
          gateway:(.resources.components.gateway // null),
          msgworker:(.resources.components.msgworker // null),
          agent_worker:(.resources.components["agent-worker"] // null)
        }
      ],
      scenarios: .
    }' "${SCENARIO_SUMMARY_FILES[@]}" >"$OUT_DIR/summary.json"

  {
    echo "# Nonoka IM Kubernetes benchmark"
    echo
    echo "- Status: **$status**"
    echo "- Generated: $generated"
    echo "- Cluster/context: \`$CLUSTER_NAME\` / \`$KUBE_CONTEXT\`"
    echo "- Namespace/release: \`$NAMESPACE\` / \`$RELEASE\`"
    echo "- Endpoint: $BASE_URL / $WS_URL"
    echo "- Bench mode: \`$BENCH_MODE\` (base deficit threshold ${MAX_SENT_DEFICIT_PCT}%)"
    echo "- Environment: [\`environment.txt\`](environment.txt)"
    echo
    echo "> kind runs on one Docker host with shared CPU/IO and a single Kafka broker. Results are deployment regression and HA-behaviour evidence, not production capacity."
    echo
    echo "## Scenarios"
    echo
    echo "| Scenario | Status | Users | Offered | Sent | Deficit % | ACK % | Latency p50/p95/p99 ms | Runs | Reconnects | Kafka | DLQ Δ |"
    echo "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |"
    for file in "${SCENARIO_SUMMARY_FILES[@]}"; do
      jq -r '
        [.scenario, .status,
         ((.headline.users // 0) | tostring),
         (if .headline.expected_sends == null then "-" else (.headline.expected_sends | tostring) end),
         ((.headline.sent // 0) | tostring),
         (if .headline.sent_deficit_pct == null then "-" else ((.headline.sent_deficit_pct * 100 | round) / 100 | tostring) end),
         (if .headline.ack_ratio_pct == null then "-" else ((.headline.ack_ratio_pct * 100 | round) / 100 | tostring) end),
         ((.headline.latency_p50_ms // "-") | tostring) + "/" +
         ((.headline.latency_p95_ms // "-") | tostring) + "/" +
         ((.headline.latency_p99_ms // "-") | tostring),
         (if .headline.runs_completed == null then "-" else (.headline.runs_completed | tostring) end),
         (if .headline.reconnects == null then "-" else (.headline.reconnects | tostring) end),
         .headline.kafka,
         (.headline.dlq_delta | tostring)] | @tsv
      ' "$file" | awk -F'\t' '{printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12}'
    done
    echo
    echo "Offered is the scheduler's expected sends for the measured window; Sent is completed client sends. A deficit above the threshold is a fail in sustainable mode and saturated (exit 2) in stress mode."
    echo "Latency is ACK latency for IM scenarios and send-attempt → terminal run event for \`agent-32\`."
    echo "Group p50/p95/p99 are maximum shard values (conservative upper bounds)."
    echo "Kafka is shown as state/lag; DLQ Δ is IM/agent end-offset delta."
    echo
    echo "## Resource pressure"
    echo
    echo "cAdvisor CPU is the cgroup delta over the before/after capture window. Throttling is evidence, not a pass/fail signal: a healthy run with high throttling means the pod is CPU-limited, not that the application regressed."
    echo
    echo "| Scenario | Evidence | Gateway cores/limit | GW util | GW throttle | Msgworker cores/limit | MW util | MW throttle | MW memory |"
    echo "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for file in "${SCENARIO_SUMMARY_FILES[@]}"; do
      jq -r '
        def cores: if . == null then "n/a" else ((. * 1000 | round) / 1000 | tostring) end;
        def pair: if . == null then "n/a"
                  else ((.cpu_actual_cores_sum | cores) + "/" + (.cpu_limit_cores_sum | cores)) end;
        def pct: if . == null then "n/a" else (((. * 10 | round) / 10 | tostring) + "%") end;
        def ratio: if . == null then "n/a" else (((. * 1000 | round) / 10 | tostring) + "%") end;
        def mib: if . == null then "n/a" else (((. / 1048576 * 10 | round) / 10 | tostring) + " MiB") end;
        ((.resources // {}) | .components // {}) as $c
        | [.scenario,
           (if ((.resources // {}).status // "skip") == "pass" then "captured"
            else (((.resources // {}).status // "skip")) end),
           ($c.gateway | pair),
           ($c.gateway | if . == null then "n/a" else (.cpu_actual_pct_of_limit_max | pct) end),
           ($c.gateway | if . == null then "n/a" else (.cpu_throttled_ratio_max | ratio) end),
           ($c.msgworker | pair),
           ($c.msgworker | if . == null then "n/a" else (.cpu_actual_pct_of_limit_max | pct) end),
           ($c.msgworker | if . == null then "n/a" else (.cpu_throttled_ratio_max | ratio) end),
           ($c.msgworker | if . == null then "n/a" else (.memory_working_set_bytes_sum | mib) end)
          ] | @tsv
      ' "$file" | awk -F'\t' '{printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", $1,$2,$3,$4,$5,$6,$7,$8,$9}'
    done
    echo
    local any_resource_skip=0
    for file in "${SCENARIO_SUMMARY_FILES[@]}"; do
      if [[ "$(jq -r '.resources.status // "skip"' "$file")" != "pass" ]]; then
        any_resource_skip=1
      fi
    done
    if (( any_resource_skip == 1 )); then
      echo "At least one scenario has skipped resource evidence. That is not a pass: read \`resources.md\` / \`cgroup/availability.log\` before treating a throttling difference as a regression."
      echo
    fi
    if [[ "$PROFILE" == "1" ]]; then
      echo "CPU profiles were captured per scenario under \`<scenario>/metrics/profiles/\` (${PROFILE_SECONDS}s)."
      echo
    fi
    local any_skip=0 any_fail=0 any_saturated=0
    for file in "${SCENARIO_SUMMARY_FILES[@]}"; do
      s="$(jq -r '.status' "$file")"
      [[ "$s" == "incomplete" ]] && any_skip=1
      [[ "$s" == "saturated" ]] && any_saturated=1
      [[ "$s" == "fail" ]] && any_fail=1
    done
    if (( any_fail == 1 )); then
      echo "## Failures"
      echo
      for file in "${SCENARIO_SUMMARY_FILES[@]}"; do
        jq -r '.scenario as $s | .failures[]? | "- " + $s + ": " + .' "$file"
      done
      echo
    fi
    if (( any_saturated == 1 )); then
      echo "## Saturated scenarios"
      echo
      echo "These runs did not deliver the offered load within the configured deficit. Saturated is not a pass; the script exits 2."
      echo
      for file in "${SCENARIO_SUMMARY_FILES[@]}"; do
        jq -r '.scenario as $s | .gates[]? | select(.status == "saturated") | "- " + $s + ": " + .detail' "$file"
      done
      echo
    fi
    if (( any_skip == 1 )); then
      echo "## Skipped gates"
      echo
      echo "At least one gate was skipped because its evidence was unavailable. It is not a pass; see the per-scenario \`summary.json\`."
      echo
    fi
    echo "## Per-scenario reports"
    echo
    for file in "${SCENARIO_SUMMARY_FILES[@]}"; do
      local dir
      dir="$(dirname "$file")"
      echo "- [\`${dir#"$OUT_DIR"/}\`](${dir#"$OUT_DIR"/}/summary.md) — raw JSON, logs, metrics, top and Kafka snapshots"
    done
    echo
    echo "## Re-run"
    echo
    echo '```bash'
    echo "make k8s-up"
    echo "make k8s-bench"
    echo 'make k8s-bench ARGS="BENCH_MODE=stress SCENARIOS=p2p-300"'
    echo "make k8s-down"
    echo '```'
    echo
    echo "See [docs/benchmarks/k8s-benchmark.md](../../../../docs/benchmarks/k8s-benchmark.md) for methodology and limitations."
  } >"$OUT_DIR/summary.md"

  info "overall summary: $OUT_DIR/summary.json"
  info "overall summary: $OUT_DIR/summary.md"
}

HPA_FROZEN=0
HPA_BACKUP_FILE=""

freeze_hpas() {
  [[ "$FREEZE_HPA" == "1" ]] || { info "FREEZE_HPA=0: leaving autoscalers active"; return 0; }
  HPA_BACKUP_FILE="$OUT_DIR/hpa-before.json"
  if ! kc get hpa -n "$NAMESPACE" -l 'app.kubernetes.io/name=nonoka-im' -o json >"$HPA_BACKUP_FILE" 2>/dev/null; then
    rm -f "$HPA_BACKUP_FILE"
    warn "could not read HPAs; benchmark will run with autoscaling active"
    return 0
  fi
  local count
  count="$(jq -r '.items | length' "$HPA_BACKUP_FILE" 2>/dev/null || echo 0)"
  if (( count == 0 )); then
    info "no application HPAs found; nothing to freeze"
    return 0
  fi
  local name current
  while IFS=$'\t' read -r name current; do
    [[ -n "$name" ]] || continue
    is_uint "$current" || current=1
    (( current >= 1 )) || current=1
    if kc patch hpa "$name" -n "$NAMESPACE" --type=merge \
      -p "{\"spec\":{\"minReplicas\":$current,\"maxReplicas\":$current}}" >/dev/null 2>&1; then
      info "froze HPA $name at replicas=$current for measured scenarios"
    else
      warn "could not freeze HPA $name; it may scale during the run"
    fi
  done < <(jq -r '.items[] | [.metadata.name, (.status.currentReplicas // .spec.minReplicas // 1)] | @tsv' "$HPA_BACKUP_FILE")
  HPA_FROZEN=1
}

restore_hpas() {
  (( HPA_FROZEN == 1 )) || return 0
  if [[ -z "$HPA_BACKUP_FILE" || ! -s "$HPA_BACKUP_FILE" ]]; then
    HPA_FROZEN=0
    return 0
  fi
  local name min max
  while IFS=$'\t' read -r name min max; do
    [[ -n "$name" ]] || continue
    kc patch hpa "$name" -n "$NAMESPACE" --type=merge \
      -p "{\"spec\":{\"minReplicas\":${min:-1},\"maxReplicas\":${max:-1}}}" >/dev/null 2>&1 || \
      warn "could not restore HPA $name"
  done < <(jq -r '.items[] | [.metadata.name, (.spec.minReplicas // 1), (.spec.maxReplicas // 1)] | @tsv' "$HPA_BACKUP_FILE")
  HPA_FROZEN=0
  info "restored HPA min/max after benchmark"
}

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  local pid
  for pid in "${BENCH_LOAD_PIDS[@]:-}"; do
    [[ -n "$pid" ]] || continue
    if kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  for pid in "${PROFILE_PIDS[@]:-}"; do
    [[ -n "$pid" ]] || continue
    if kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  restore_hpas || true
  exit "$rc"
}
trap cleanup EXIT INT TERM

main() {
  parse_args "$@"
  validate_env
  parse_scenarios
  validate_scenarios
  compute_setup_requirements

  if [[ "$DRY_RUN" == "1" ]]; then
    print_plan
    exit 0
  fi

  if [[ ! -f "$ROOT/scripts/lib/k8s.sh" ]]; then
    fail "scripts/lib/k8s.sh is missing. This benchmark depends on the multi-node lab helpers; merge/rebase the lab work package (or run make k8s-up from a tree that contains it)."
  fi
  # shellcheck source=lib/k8s.sh
  source "$ROOT/scripts/lib/k8s.sh"
  export CLUSTER_NAME NAMESPACE RELEASE KUBE_CONTEXT
  export KAFKA_POD MONGO_POD POSTGRES_POD KAFKA_BOOTSTRAP METRICS_TOKEN MONGO_DB

  local tool
  for tool in kubectl jq curl awk sed grep; do
    command -v "$tool" >/dev/null 2>&1 || fail "$tool is required in PATH"
  done
  if [[ "$BUILD" == "1" ]]; then
    command -v go >/dev/null 2>&1 || fail "go is required to build load generators (or set BUILD=0)"
  fi
  if [[ "$CAPTURE_CGROUP" == "1" ]] && ! command -v python3 >/dev/null 2>&1; then
    warn "python3 is unavailable; cAdvisor evidence will be marked skipped"
  fi
  if [[ "$PROFILE" == "1" && -z "$OBSERVABILITY_PPROF_TOKEN" ]]; then
    warn "PROFILE=1 without OBSERVABILITY_PPROF_TOKEN; pprof endpoints may return 401 (warning only)"
  fi

  mkdir -p "$OUT_DIR"
  info "reports: $OUT_DIR"
  info "kind lab only; this is not a production capacity benchmark"

  build_binaries
  preflight_cluster
  ensure_state_context
  setup_state
  write_environment
  freeze_hpas

  local name status failed=0 nonpass=0
  for name in "${SELECTED_SCENARIOS[@]}"; do
    status=0
    run_scenario "$name" || status=$?
    case "$status" in
      0) ;;
      2) nonpass=1 ;;
      *) failed=1 ;;
    esac
  done

  write_overall_summary
  if (( failed == 1 )); then
    fail "one or more benchmark scenarios failed; see $OUT_DIR/summary.md"
  fi
  if (( nonpass == 1 )); then
    warn "benchmark completed without a failure, but at least one gate was skipped or saturated; it is not a pass"
    echo "NOT PASS: $OUT_DIR/summary.md" >&2
    exit 2
  fi
  info "all selected benchmark scenarios passed"
}

main "$@"
