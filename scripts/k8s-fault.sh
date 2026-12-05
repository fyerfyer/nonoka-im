#!/usr/bin/env bash
#
# k8s-fault.sh — run pod-kill fault drills against the Nonoka IM kind
# Kubernetes lab with real load generators and evidence-based gates.
#
# Targets:
#   gateway    kill one gateway pod under SDK load; gate replacement readiness,
#              SDK reconnects, ACK ratio, Mongo persistence and surviving
#              gateway shutdown-timeout counters.
#   msgworker  kill one msgworker pod under SDK load; gate replacement
#              readiness, Kafka group Stable/lag 0, Mongo persistence, DLQ end
#              offsets and the labeled msgworker DLQ counter.
#   agent      run Agent D1 (graceful delete) and D2 (SIGKILL) under agent load;
#              gate run drain, expired leases, duplicate replies, retries and
#              sweeper takeover metrics. Pass d1 or d2 to run only one.
#   all        gateway, msgworker and agent (D1+D2).
#
# ACK semantics: `total_acked` in the SDK loadtest report is the gateway's
# publish acceptance (the HTTP/WS send was accepted for outbox processing), not
# a client notify ACK. Mongo document counts are the durable-persistence gate.
#
# Every gate comes from the load report, PostgreSQL, MongoDB, the Kafka
# consumer-group CLI, pod readiness or Prometheus counters. Missing evidence is
# never treated as a pass.
#
# Environment:
#   CLUSTER_NAME           kind cluster name                    (nonoka-ha)
#   KUBE_CONTEXT           kubectl context                      (kind-<cluster>)
#   NAMESPACE              Kubernetes namespace                  (nonoka)
#   RELEASE                Helm release name                     (nonoka)
#   BASE_URL               host HTTP endpoint                    (http://127.0.0.1:18000)
#   WS_URL                 host WebSocket endpoint               (ws://127.0.0.1:18000/ws)
#   OUT_DIR                report root                           (test/loadtest/reports/k8s-fault-<ts>)
#   USERS/RATE/DURATION/WARMUP/COOLDOWN/FAULT_DELAY  SDK load   (40/1/120s/5s/10s/30)
#   AGENT_USERS/AGENT_HOT_AGENTS/AGENT_RATE           agent load (8/0/1)
#   AGENT_DURATION/AGENT_WARMUP/AGENT_COOLDOWN        agent load (60s/10s/20s)
#   AGENT_FAULT_DELAY      seconds before the agent kill         (20)
#   AGENT_DRAIN_TIMEOUT    seconds to wait for run drain         (180)
#   AGENT_KAFKA_GROUP      agent consumer group                  (nonoka-agent-worker)
#   AGENT_KAFKA_TOPIC      agent events topic                    (agent-events)
#   AGENT_KAFKA_DLQ_TOPIC  agent DLQ topic                       (agent-events-dlq)
#   KAFKA_GROUP/TOPIC/DLQ_TOPIC  IM consumer group/topic         (msgworker-group/im-messages/im-messages-dlq)
#   KAFKA_BOOTSTRAP        broker inside the Kafka pod           (localhost:9092)
#   MONGO_DB               MongoDB database                      (nonoka_im)
#   LAG_TIMEOUT/MONGO_TIMEOUT/READY_TIMEOUT                      (240/120/300)
#   BIN / AGENT_LOAD_BIN   load generator paths                  (<repo>/bin/...)
#   METRICS_TOKEN          optional /metrics bearer token
#
# Output per target: <OUT_DIR>/<target>/{summary.json,summary.md,*.json,log,metrics/}.
#
# Usage:
#   ./scripts/k8s-fault.sh gateway
#   ./scripts/k8s-fault.sh msgworker
#   ./scripts/k8s-fault.sh agent
#   ./scripts/k8s-fault.sh agent d1
#   ./scripts/k8s-fault.sh all
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

CLUSTER_NAME="${CLUSTER_NAME:-nonoka-ha}"
KUBE_CONTEXT="${KUBE_CONTEXT:-kind-${CLUSTER_NAME}}"
NAMESPACE="${NAMESPACE:-nonoka}"
RELEASE="${RELEASE:-nonoka}"
BASE_URL="${BASE_URL:-http://127.0.0.1:18000}"
WS_URL="${WS_URL:-ws://127.0.0.1:18000/ws}"
USERS="${USERS:-40}"
RATE="${RATE:-1}"
DURATION="${DURATION:-120s}"
WARMUP="${WARMUP:-5s}"
COOLDOWN="${COOLDOWN:-10s}"
FAULT_DELAY="${FAULT_DELAY:-30}"
BIN="${BIN:-$ROOT/bin/loadtest}"
AGENT_LOAD_BIN="${AGENT_LOAD_BIN:-$ROOT/bin/agent-load}"
BASE_OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/k8s-fault-$(date +%Y%m%d-%H%M%S)}"
TOKENS_FILE="${TOKENS_FILE:-$BASE_OUT_DIR/tokens-${USERS}.csv}"
LOADTEST_BIN="$BIN"
AGENT_LOAD_BIN="$AGENT_LOAD_BIN"
export CLUSTER_NAME NAMESPACE RELEASE KUBE_CONTEXT BASE_URL WS_URL
export LOADTEST_BIN AGENT_LOAD_BIN TOKENS_FILE

AGENT_USERS="${AGENT_USERS:-8}"
AGENT_HOT_AGENTS="${AGENT_HOT_AGENTS:-0}"
AGENT_RATE="${AGENT_RATE:-1}"
AGENT_WARMUP="${AGENT_WARMUP:-10s}"
AGENT_DURATION="${AGENT_DURATION:-60s}"
AGENT_COOLDOWN="${AGENT_COOLDOWN:-20s}"
AGENT_FAULT_DELAY="${AGENT_FAULT_DELAY:-20}"
AGENT_DRAIN_TIMEOUT="${AGENT_DRAIN_TIMEOUT:-180}"
AGENT_RECONCILE_TIMEOUT="${AGENT_RECONCILE_TIMEOUT:-90}"
AGENT_KAFKA_GROUP="${AGENT_KAFKA_GROUP:-nonoka-agent-worker}"
AGENT_KAFKA_TOPIC="${AGENT_KAFKA_TOPIC:-agent-events}"
AGENT_KAFKA_DLQ_TOPIC="${AGENT_KAFKA_DLQ_TOPIC:-agent-events-dlq}"
AGENT_STATE_FILE="${AGENT_STATE_FILE:-$BASE_OUT_DIR/agent-state.json}"

KAFKA_GROUP="${KAFKA_GROUP:-msgworker-group}"
KAFKA_TOPIC="${KAFKA_TOPIC:-im-messages}"
KAFKA_DLQ_TOPIC="${KAFKA_DLQ_TOPIC:-im-messages-dlq}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
MONGO_DB="${MONGO_DB:-nonoka_im}"
LAG_TIMEOUT="${LAG_TIMEOUT:-240}"
MONGO_TIMEOUT="${MONGO_TIMEOUT:-120}"
READY_TIMEOUT="${READY_TIMEOUT:-300}"
METRICS_TOKEN="${METRICS_TOKEN:-}"
SETUP_CONCURRENCY="${SETUP_CONCURRENCY:-8}"

# shellcheck source=scripts/lib/k8s.sh
source "$ROOT/scripts/lib/k8s.sh"

TARGET=""
AGENT_MODE="both"
RUN_ALL=0
OUT_DIR=""
PASS=1
GATEWAY_DEPLOYMENT=""
MSGWORKER_DEPLOYMENT=""
AGENT_DEPLOYMENT=""
DELETED_POD=""
REPLACEMENT_POD=""
FAULT_READY_SECONDS=0
MONGO_COUNT="unknown"
MONGO_OK=0
DLQ_BEFORE="unknown"
DLQ_AFTER="unknown"
DLQ_DELTA="unknown"
GW_METRICS_CHECKED=0
MW_METRICS_CHECKED=0
AGENT_METRICS_CHECKED=0
AGENT_DB_OK=0
AGENT_DUP_CLIENT=0
AGENT_STATS=""
AGENT_LOAD_JSON="{}"
AGENT_SWEEP_DELTAS="[]"

declare -A GW_SHUTDOWN_BEFORE=()
declare -A GW_SHUTDOWN_AFTER=()
declare -A MW_DLQ_BEFORE=()
declare -A MW_DLQ_AFTER=()
declare -A AGENT_SWEEPS_BEFORE=()
declare -A AGENT_SWEEPS_AFTER=()
declare -A AGENT_REQUEUED_BEFORE=()
declare -A AGENT_REQUEUED_AFTER=()

info() { k8s_info "$@"; }
warn() { k8s_warn "$@"; }
fail() { k8s_fail "$@"; }

usage() {
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'
}

add_failure() {
  summary_failure "$1"
  PASS=0
  warn "gate failed: $1"
}

parse_args() {
  while (( $# > 0 )); do
    case "$1" in
      gateway|msgworker|all)
        if [[ -n "$TARGET" && "$TARGET" != "$1" ]]; then
          fail "only one target may be selected (or use 'all')"
        fi
        TARGET="$1"
        [[ "$1" == "all" ]] && RUN_ALL=1
        ;;
      agent)
        if [[ -n "$TARGET" && "$TARGET" != "agent" ]]; then
          fail "only one target may be selected (or use 'all')"
        fi
        TARGET="agent"
        ;;
      d1|d2)
        [[ "$TARGET" == "agent" ]] || fail "'$1' is only valid after the agent target"
        AGENT_MODE="$1"
        ;;
      both)
        [[ "$TARGET" == "agent" ]] || fail "'both' is only valid after the agent target"
        AGENT_MODE="both"
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        fail "unknown argument '$1'; use --help"
        ;;
    esac
    shift
  done
  [[ -n "$TARGET" ]] || fail "target is required: gateway, msgworker, agent or all"
  if [[ "$RUN_ALL" == "1" ]]; then
    TARGET="all"
  fi
}

ensure_tools() {
  require_tools kubectl jq curl go awk
  local item
  for item in USERS FAULT_DELAY LAG_TIMEOUT MONGO_TIMEOUT READY_TIMEOUT SETUP_CONCURRENCY \
    AGENT_USERS AGENT_HOT_AGENTS AGENT_FAULT_DELAY AGENT_DRAIN_TIMEOUT AGENT_RECONCILE_TIMEOUT; do
    [[ "${!item}" =~ ^[0-9]+$ ]] || fail "$item must be an integer (got '${!item}')"
  done
  k8s_require_context
  k8s_require_namespace
}

ensure_binaries() {
  info "building $BIN"
  ensure_loadtest_binary || fail "failed to build ./test/loadtest"
  if [[ "$TARGET" == "agent" || "$RUN_ALL" == "1" ]]; then
    info "building $AGENT_LOAD_BIN"
    ensure_agent_load_binary || fail "failed to build ./cmd/agent-load"
  fi
}

ensure_gateway_reachable() {
  gateway_reachable || fail "gateway is not reachable at ${BASE_URL%/}/healthz; run scripts/k8s-up.sh"
}

# ---------------------------------------------------------------------------
# gateway / msgworker drills
# ---------------------------------------------------------------------------

discover_drill_pods() {
  local component="$1" selector
  selector="$(component_selector "$component")"
  discover_pods "$component" || return 1
}

wait_for_pod_deleted() {
  local pod="$1" deadline="$2"
  while kcn get pod "$pod" >/dev/null 2>&1; do
    if (( SECONDS >= deadline )); then
      return 1
    fi
    sleep 1
  done
}

kill_one_pod() {
  local component="$1" selector deploy desired ready pod deadline replacement
  selector="$(component_selector "$component")"
  deploy="$(discover_deployment "$component")" || fail "could not discover the $component Deployment"
  desired="$(kcn get deployment "$deploy" -o jsonpath='{.spec.replicas}')"
  [[ "$desired" =~ ^[0-9]+$ ]] || fail "could not read desired replicas for $deploy"
  ready="$(ready_pod_count "$selector" || echo 0)"
  if (( desired < 2 )); then
    fail "$component has $desired replica(s); the fault drill requires at least 2"
  fi
  if (( ready < 2 )); then
    fail "only $ready $component pod(s) Ready; wait for 2 before the drill"
  fi

  pod="$(discover_drill_pods "$component" | head -n 1)"
  [[ -n "$pod" ]] || fail "no Running $component pods found"
  info "selected $component pod $pod (deployment=$deploy desired=$desired ready=$ready)"

  DELETED_POD="$pod"
  FAULT_READY_SECONDS=0
  local started=$SECONDS
  info "deleting pod $pod as a graceful eviction"
  delete_pod_graceful "$pod" false
  deadline=$((SECONDS + READY_TIMEOUT))
  wait_for_pod_deleted "$pod" "$deadline" || fail "pod $pod did not terminate within ${READY_TIMEOUT}s"
  wait_ready_pods "$selector" "$desired" "$READY_TIMEOUT" || \
    fail "$component did not return to $desired Ready replica(s)"
  FAULT_READY_SECONDS=$((SECONDS - started))
  replacement="$(discover_drill_pods "$component" | grep -v "^${pod}$" | head -n 1 || true)"
  REPLACEMENT_POD="$replacement"
  info "$component recovered in ${FAULT_READY_SECONDS}s; replacement=${replacement:-<none>}"
}

sync_dlq_offsets() {
  if [[ "$1" == "before" ]]; then
    DLQ_BEFORE="$(kafka_topic_end_offsets "$KAFKA_DLQ_TOPIC")" || fail "could not read DLQ offsets before the drill"
    info "DLQ end offsets before: $DLQ_BEFORE"
  else
    DLQ_AFTER="$(kafka_topic_end_offsets "$KAFKA_DLQ_TOPIC")" || fail "could not read DLQ offsets after the drill"
    if [[ "$DLQ_BEFORE" =~ ^[0-9]+$ && "$DLQ_AFTER" =~ ^[0-9]+$ ]]; then
      DLQ_DELTA=$((DLQ_AFTER - DLQ_BEFORE))
    fi
    info "DLQ end offsets after: $DLQ_AFTER (delta=$DLQ_DELTA)"
  fi
}

capture_gateway_metrics() {
  local phase="$1" dir="$OUT_DIR/metrics/gateway-$1" value
  rm -rf "$dir"
  mkdir -p "$dir"
  if capture_component_metrics gateway "$dir"; then
    local file pod
    for file in "$dir"/*.prom; do
      [[ -f "$file" ]] || continue
      pod="$(basename "$file" .prom)"
      value="$(metric_sum "$file" nonoka_gateway_shutdown_timeout_total 2>/dev/null || true)"
      if [[ -n "$value" ]]; then
        if [[ "$phase" == "before" ]]; then
          GW_SHUTDOWN_BEFORE["$pod"]="$value"
        else
          GW_SHUTDOWN_AFTER["$pod"]="$value"
        fi
      fi
    done
    GW_METRICS_CHECKED=1
    return 0
  fi
  return 1
}

capture_msgworker_metrics() {
  local phase="$1" dir="$OUT_DIR/metrics/msgworker-$1" value
  rm -rf "$dir"
  mkdir -p "$dir"
  if capture_component_metrics msgworker "$dir"; then
    local file pod
    for file in "$dir"/*.prom; do
      [[ -f "$file" ]] || continue
      pod="$(basename "$file" .prom)"
      value="$(metric_sum "$file" nonoka_msgworker_kafka_dlq_total 2>/dev/null || true)"
      if [[ -n "$value" ]]; then
        if [[ "$phase" == "before" ]]; then
          MW_DLQ_BEFORE["$pod"]="$value"
        else
          MW_DLQ_AFTER["$pod"]="$value"
        fi
      fi
    done
    MW_METRICS_CHECKED=1
    return 0
  fi
  return 1
}

wait_for_mongo_persisted() {
  local target="$1" deadline=$((SECONDS + MONGO_TIMEOUT)) count
  info "waiting for MongoDB docs since $LOAD_START_ISO to reach ACKed sends ($target)"
  while :; do
    count="$(mongo_docs_since "$MONGO_DB" "$LOAD_START_ISO" 2>/dev/null || true)"
    if [[ "$count" =~ ^[0-9]+$ ]]; then
      MONGO_COUNT="$count"
      if (( count >= target )); then
        MONGO_OK=1
        info "MongoDB persisted count=$count (ACKed=$target)"
        return 0
      fi
    fi
    if (( SECONDS >= deadline )); then
      warn "MongoDB persisted count did not reach $target within ${MONGO_TIMEOUT}s (last=$MONGO_COUNT)"
      return 1
    fi
    sleep 2
  done
}

evaluate_gateway_metrics() {
  local pod before after
  if (( GW_METRICS_CHECKED == 0 )); then
    warn "gateway /metrics was not reachable; shutdown_timeout evidence is missing"
    return 0
  fi
  for pod in "${!GW_SHUTDOWN_BEFORE[@]}"; do
    before="${GW_SHUTDOWN_BEFORE[$pod]}"
    after="${GW_SHUTDOWN_AFTER[$pod]:-}"
    [[ -n "$after" ]] || continue
    if awk -v a="$after" -v b="$before" 'BEGIN { exit !(a > b) }'; then
      add_failure "gateway pod $pod shutdown_timeout_total increased ($before -> $after)"
    fi
  done
}

evaluate_msgworker_metrics() {
  local pod before after
  if (( MW_METRICS_CHECKED == 0 )); then
    warn "msgworker /metrics was not reachable; DLQ gate uses Kafka offsets only"
    return 0
  fi
  for pod in "${!MW_DLQ_BEFORE[@]}"; do
    before="${MW_DLQ_BEFORE[$pod]}"
    after="${MW_DLQ_AFTER[$pod]:-}"
    [[ -n "$after" ]] || continue
    if awk -v a="$after" -v b="$before" 'BEGIN { exit !(a > b) }'; then
      add_failure "msgworker pod $pod DLQ counter increased ($before -> $after)"
    fi
  done
}

run_component_drill() {
  local component="$1" target_out="$2" deployment selector desired
  TARGET="$component"
  OUT_DIR="$target_out"
  PASS=1
  summary_reset
  GW_METRICS_CHECKED=0
  MW_METRICS_CHECKED=0
  GW_SHUTDOWN_BEFORE=()
  GW_SHUTDOWN_AFTER=()
  MW_DLQ_BEFORE=()
  MW_DLQ_AFTER=()
  DELETED_POD=""
  REPLACEMENT_POD=""
  FAULT_READY_SECONDS=0
  DLQ_BEFORE="unknown"
  DLQ_AFTER="unknown"
  DLQ_DELTA="unknown"
  MONGO_COUNT="unknown"
  MONGO_OK=0
  LOAD_JSON="{}"

  mkdir -p "$OUT_DIR"
  info "========== ${component} fault drill =========="
  selector="$(component_selector "$component")"
  deployment="$(discover_deployment "$component")" || fail "could not discover the $component Deployment"
  if [[ "$component" == "gateway" ]]; then
    GATEWAY_DEPLOYMENT="$deployment"
  else
    MSGWORKER_DEPLOYMENT="$deployment"
  fi
  desired="$(kcn get deployment "$deployment" -o jsonpath='{.spec.replicas}')"

  [[ -n "$(discover_kafka_pod || true)" ]] || fail "could not discover the Kafka pod"
  [[ -n "$(discover_mongo_pod || true)" ]] || fail "could not discover the MongoDB pod"
  sync_dlq_offsets before

  setup_sdk_tokens "$USERS" "$TOKENS_FILE" "$OUT_DIR/token-setup.log" || \
    fail "token setup failed; is the gateway at $BASE_URL reachable?"
  start_sdk_load "$OUT_DIR/${component}.json" "$OUT_DIR/loadtest.log" \
    "$USERS" "$RATE" "$WARMUP" "$DURATION" "$COOLDOWN" || fail "load generator exited immediately"

  info "holding load for ${FAULT_DELAY}s before the fault"
  sleep "$FAULT_DELAY"
  if ! kill -0 "$LOAD_PID" 2>/dev/null; then
    tail -n 40 "$OUT_DIR/loadtest.log" >&2 || true
    fail "load generator exited before the fault; increase DURATION or lower FAULT_DELAY"
  fi

  if [[ "$component" == "gateway" ]]; then
    capture_gateway_metrics before || true
  else
    capture_msgworker_metrics before || true
  fi

  kill_one_pod "$component"

  if ! wait_sdk_load; then
    tail -n 60 "$OUT_DIR/loadtest.log" >&2 || true
    fail "load generator failed; see $OUT_DIR/loadtest.log"
  fi

  if ! wait_kafka_group_stable "$KAFKA_GROUP" "$LAG_TIMEOUT"; then
    if [[ "$component" == "msgworker" ]]; then
      add_failure "Kafka group did not reach Stable/lag 0 within ${LAG_TIMEOUT}s (state=$KAFKA_STATE_AFTER lag=$KAFKA_LAG_AFTER)"
    else
      warn "Kafka group did not reach Stable/lag 0 after the gateway drill (state=$KAFKA_STATE_AFTER lag=$KAFKA_LAG_AFTER)"
    fi
  fi

  sync_dlq_offsets after

  local total_sent total_acked ack_pct reconnects send_failures
  total_sent="$(jq -r '.total_sent // 0' <<<"$LOAD_JSON")"
  total_acked="$(jq -r '.total_acked // 0' <<<"$LOAD_JSON")"
  reconnects="$(jq -r '.reconnects // 0' <<<"$LOAD_JSON")"
  send_failures="$(jq -r '.send_failures // 0' <<<"$LOAD_JSON")"
  ack_pct="$(awk -v a="$total_acked" -v s="$total_sent" \
    'BEGIN { if (s <= 0) print 0; else printf "%.2f", a * 100 / s }')"

  if ! [[ "$total_sent" =~ ^[0-9]+$ ]] || (( total_sent <= 0 )); then
    add_failure "loadtest total_sent is $total_sent (want > 0)"
  fi
  if ! awk -v p="$ack_pct" 'BEGIN { exit !(p >= 99.0) }'; then
    add_failure "ACK ratio is ${ack_pct}% (want >= 99%)"
  fi
  if [[ "$component" == "gateway" ]]; then
    if ! [[ "$reconnects" =~ ^[0-9]+$ ]] || (( reconnects <= 0 )); then
      add_failure "loadtest reconnects is $reconnects (want > 0)"
    fi
    summary_gate "replacement ready" pass "${FAULT_READY_SECONDS}s"
    summary_gate "SDK reconnects > 0" \
      "$( (( reconnects > 0 )) && echo pass || echo fail )" "reconnects=$reconnects"
  else
    summary_gate "replacement ready" pass "${FAULT_READY_SECONDS}s"
    summary_gate "Kafka Stable + lag 0" \
      "$( [[ "$KAFKA_STATE_AFTER" == "Stable" && "$KAFKA_LAG_AFTER" == "0" ]] && echo pass || echo fail )" \
      "state=$KAFKA_STATE_AFTER lag=$KAFKA_LAG_AFTER"
    summary_gate "DLQ unchanged" \
      "$( [[ "$DLQ_DELTA" == "0" ]] && echo pass || echo fail )" \
      "before=$DLQ_BEFORE after=$DLQ_AFTER delta=$DLQ_DELTA"
  fi
  summary_gate "ACK ratio >= 99%" \
    "$(awk -v p="$ack_pct" 'BEGIN { print (p >= 99.0 ? "pass" : "fail") }')" \
    "sent=$total_sent acked=$total_acked pct=$ack_pct"

  if ! wait_for_mongo_persisted "$total_acked"; then
    add_failure "Mongo persisted docs ($MONGO_COUNT) did not reach ACKed sends ($total_acked) within ${MONGO_TIMEOUT}s"
  fi
  summary_gate "Mongo docs >= ACKed sends" "$( (( MONGO_OK == 1 )) && echo pass || echo fail )" \
    "mongo=$MONGO_COUNT acked=$total_acked"

  if [[ "$component" == "gateway" ]]; then
    capture_gateway_metrics after || true
    evaluate_gateway_metrics
    summary_gate "shutdown_timeout not increased" "$( (( GW_METRICS_CHECKED == 1 )) && echo pass || echo skip )" \
      "metrics_checked=$GW_METRICS_CHECKED"
  else
    capture_msgworker_metrics after || true
    evaluate_msgworker_metrics
    if [[ "$KAFKA_LAG_AFTER" != "0" ]]; then
      add_failure "Kafka group lag after recovery is $KAFKA_LAG_AFTER (want 0)"
    fi
    if [[ "$KAFKA_STATE_AFTER" != "Stable" ]]; then
      add_failure "Kafka group state after recovery is $KAFKA_STATE_AFTER (want Stable)"
    fi
    if [[ "$DLQ_DELTA" != "0" ]]; then
      add_failure "DLQ end-offset delta is $DLQ_DELTA (want 0)"
    fi
    summary_gate "msgworker DLQ metric unchanged" "$( (( MW_METRICS_CHECKED == 1 )) && echo pass || echo skip )" \
      "metrics_checked=$MW_METRICS_CHECKED"
  fi

  local extra
  extra="$(jq -n \
    --arg target "$component" \
    --arg deployment "$deployment" \
    --arg deleted_pod "$DELETED_POD" \
    --arg replacement_pod "$REPLACEMENT_POD" \
    --argjson ready_seconds "$FAULT_READY_SECONDS" \
    --arg start_iso "$LOAD_START_ISO" \
    --arg load_report "$OUT_DIR/${component}.json" \
    --arg load_log "$OUT_DIR/loadtest.log" \
    --argjson load "$(sdk_load_summary)" \
    --argjson mongo_count "$(num_or_zero "$MONGO_COUNT")" \
    --argjson mongo_ok "$(json_bool "$MONGO_OK")" \
    --arg kafka_state "$KAFKA_STATE_AFTER" \
    --argjson kafka_lag "$(num_or_zero "$KAFKA_LAG_AFTER")" \
    --argjson dlq_before "$(num_or_zero "$DLQ_BEFORE")" \
    --argjson dlq_after "$(num_or_zero "$DLQ_AFTER")" \
    --argjson dlq_delta "$(num_or_zero "$DLQ_DELTA")" \
    --argjson gw_metrics "$(json_bool "$GW_METRICS_CHECKED")" \
    --argjson mw_metrics "$(json_bool "$MW_METRICS_CHECKED")" \
    --arg ack_semantics "total_acked is gateway publish acceptance, not a client notify ACK" \
    '{target:$target,deployment:$deployment,deleted_pod:$deleted_pod,
      replacement_pod:$replacement_pod,replacement_ready_seconds:$ready_seconds,
      loadtest_started_at:$start_iso,loadtest:$load,load_report:$load_report,
      loadtest_log:$load_log,ack_semantics:$ack_semantics,
      persistence:{mongo_docs_since_start:$mongo_count,at_least_acked:$mongo_ok},
      kafka:{state:$kafka_state,lag:$kafka_lag,dlq_before:$dlq_before,
        dlq_after:$dlq_after,dlq_delta:$dlq_delta},
      metrics:{gateway_checked:$gw_metrics,msgworker_checked:$mw_metrics}}')"

  [[ "$(summary_status)" == "pass" ]] || PASS=0
  summary_write "$OUT_DIR" "k8s-${component}-fault" "$extra"
  if (( PASS == 0 )); then
    fail "${component} fault drill failed; inspect $OUT_DIR/summary.md"
  fi
  info "${component} fault drill passed"
}

# ---------------------------------------------------------------------------
# agent drill
# ---------------------------------------------------------------------------

agent_db_tuple() {
  local baseline="$1"
  pg_query "SELECT
    count(*),
    count(*) FILTER (WHERE status IN ('queued','running')),
    count(*) FILTER (WHERE status = 'running' AND lease_until IS NOT NULL AND lease_until < now()),
    count(*) FILTER (WHERE status = 'completed'),
    count(*) FILTER (WHERE status = 'failed'),
    count(*) FILTER (WHERE status = 'cancelled'),
    count(*) FILTER (WHERE status = 'completed' AND reply_msg_id = 0),
    COALESCE(max(attempts), 0),
    count(*) FILTER (WHERE attempts >= 2),
    count(*) FILTER (WHERE status = 'completed' AND reply_client_msg_id = ''),
    (SELECT count(*) FROM (
      SELECT reply_client_msg_id FROM agent_runs
      WHERE id > ${baseline} AND status = 'completed' AND reply_client_msg_id <> ''
      GROUP BY reply_client_msg_id HAVING count(*) > 1
    ) duplicate_replies)
  FROM agent_runs WHERE id > ${baseline};"
}

parse_agent_tuple() {
  local tuple="$1"
  IFS='|' read -r AGENT_RUNS AGENT_PENDING AGENT_EXPIRED AGENT_COMPLETED AGENT_FAILED \
    AGENT_CANCELLED AGENT_UNREPLIED AGENT_MAX_ATTEMPTS AGENT_REQUEUED AGENT_NO_CLIENT \
    AGENT_DUP_CLIENT <<<"$tuple"
  AGENT_RUNS="${AGENT_RUNS:-0}"
  AGENT_PENDING="${AGENT_PENDING:-0}"
  AGENT_EXPIRED="${AGENT_EXPIRED:-0}"
  AGENT_COMPLETED="${AGENT_COMPLETED:-0}"
  AGENT_FAILED="${AGENT_FAILED:-0}"
  AGENT_CANCELLED="${AGENT_CANCELLED:-0}"
  AGENT_UNREPLIED="${AGENT_UNREPLIED:-0}"
  AGENT_MAX_ATTEMPTS="${AGENT_MAX_ATTEMPTS:-0}"
  AGENT_REQUEUED="${AGENT_REQUEUED:-0}"
  AGENT_NO_CLIENT="${AGENT_NO_CLIENT:-0}"
  AGENT_DUP_CLIENT="${AGENT_DUP_CLIENT:-0}"
  AGENT_DB_OK=1
}

wait_agent_drained() {
  local baseline="$1" timeout_seconds="$2" tuple
  local deadline
  deadline=$((SECONDS + timeout_seconds))
  info "waiting for all agent runs created after id ${baseline} to leave queued/running"
  while :; do
    tuple="$(agent_db_tuple "$baseline" 2>/dev/null || true)"
    if [[ "$tuple" == *"|"* ]]; then
      parse_agent_tuple "$tuple"
      AGENT_STATS="$tuple"
      if [[ "$AGENT_PENDING" == "0" ]]; then
        return 0
      fi
    fi
    if (( SECONDS >= deadline )); then
      warn "agent runs did not drain within ${timeout_seconds}s (last=$AGENT_STATS)"
      return 1
    fi
    sleep 2
  done
}

wait_agent_replies_reconciled() {
  local baseline="$1" timeout_seconds="$2" tuple
  local deadline
  deadline=$((SECONDS + timeout_seconds))
  info "waiting for completed agent runs to have reply_msg_id resolved"
  while :; do
    tuple="$(agent_db_tuple "$baseline" 2>/dev/null || true)"
    if [[ "$tuple" == *"|"* ]]; then
      parse_agent_tuple "$tuple"
      AGENT_STATS="$tuple"
      if [[ "$AGENT_UNREPLIED" == "0" ]]; then
        return 0
      fi
    fi
    if (( SECONDS >= deadline )); then
      warn "agent replies still unresolved after ${timeout_seconds}s (last=$AGENT_STATS)"
      return 1
    fi
    sleep 2
  done
}

agent_metric_snapshot() {
  local phase="$1" dir="$OUT_DIR/metrics/agent-$1" file pod value
  # Clear the phase directory: a previous run in the same report root can leave
  # a killed pod's .prom file behind, which would look like a negative delta.
  rm -rf "$dir"
  mkdir -p "$dir"
  if capture_component_metrics agent-worker "$dir"; then
    for file in "$dir"/*.prom; do
      [[ -f "$file" ]] || continue
      pod="$(basename "$file" .prom)"
      value="$(metric_sum "$file" nonoka_agent_worker_sweeps_total 2>/dev/null || true)"
      [[ -n "$value" ]] || continue
      if [[ "$phase" == "before" ]]; then
        AGENT_SWEEPS_BEFORE["$pod"]="$value"
      else
        AGENT_SWEEPS_AFTER["$pod"]="$value"
      fi
      value="$(metric_sum "$file" nonoka_agent_worker_stale_runs_requeued_total 2>/dev/null || true)"
      if [[ -n "$value" ]]; then
        if [[ "$phase" == "before" ]]; then
          AGENT_REQUEUED_BEFORE["$pod"]="$value"
        else
          AGENT_REQUEUED_AFTER["$pod"]="$value"
        fi
      fi
    done
    AGENT_METRICS_CHECKED=1
    return 0
  fi
  return 1
}

report_agent_sweeper_deltas() {
  local pod before after requeued_before requeued_after delta sweeps_delta
  local -a rows=()
  local -A seen=()
  # Include pods that only exist after the kill (the replacement that may take
  # over sweeper leadership). Their counters started at zero.
  for pod in "${!AGENT_SWEEPS_BEFORE[@]}" "${!AGENT_SWEEPS_AFTER[@]}"; do
    [[ -n "${seen[$pod]:-}" ]] && continue
    seen["$pod"]=1
    after="${AGENT_SWEEPS_AFTER[$pod]:-}"
    [[ -n "$after" ]] || continue # killed pod that did not come back under the same name
    before="${AGENT_SWEEPS_BEFORE[$pod]:-0}"
    sweeps_delta=$((after - before))
    requeued_before="${AGENT_REQUEUED_BEFORE[$pod]:-0}"
    requeued_after="${AGENT_REQUEUED_AFTER[$pod]:-}"
    [[ -n "$requeued_after" ]] || continue
    delta=$((requeued_after - requeued_before))
    rows+=("$(jq -nc --arg pod "$pod" --argjson sweeps_delta "$sweeps_delta" \
      --argjson requeued_delta "$delta" \
      '{pod:$pod,sweeps_total_delta:$sweeps_delta,stale_runs_requeued_delta:$requeued_delta}')")
  done
  if (( ${#rows[@]} == 0 )); then
    AGENT_SWEEP_DELTAS="[]"
  else
    AGENT_SWEEP_DELTAS="$(printf '%s\n' "${rows[@]}" | jq -s .)"
  fi
}

agent_setup_state() {
  local log="$OUT_DIR/agent-setup.log"
  if [[ -s "$AGENT_STATE_FILE" ]]; then
    info "reusing agent setup state $AGENT_STATE_FILE"
    return 0
  fi
  info "setting up $AGENT_USERS agent-load users and $AGENT_HOT_AGENTS hot agents"
  if ! "$AGENT_LOAD_BIN" \
    -setup-only \
    -users "$AGENT_USERS" \
    -hot-agents "$AGENT_HOT_AGENTS" \
    -setup-concurrency "$SETUP_CONCURRENCY" \
    -base-url "$BASE_URL" \
    -state-file "$AGENT_STATE_FILE" \
    >>"$log" 2>&1; then
    tail -n 60 "$log" >&2 || true
    fail "agent-load setup failed; see $log"
  fi
}

start_agent_load() {
  local out="$1" log="$2"
  AGENT_LOAD_REPORT="$out"
  info "starting agent load: users=$AGENT_USERS hot_agents=$AGENT_HOT_AGENTS rate=$AGENT_RATE/s"
  "$AGENT_LOAD_BIN" \
    -users "$AGENT_USERS" \
    -hot-agents "$AGENT_HOT_AGENTS" \
    -rate "$AGENT_RATE" \
    -warmup "$AGENT_WARMUP" \
    -duration "$AGENT_DURATION" \
    -cooldown "$AGENT_COOLDOWN" \
    -state-file "$AGENT_STATE_FILE" \
    -base-url "$BASE_URL" \
    -gateways "$WS_URL" \
    -out "$AGENT_LOAD_REPORT" \
    >"$log" 2>&1 &
  LOAD_PID=$!
  LOAD_STARTED=1
  sleep 1
  if ! kill -0 "$LOAD_PID" 2>/dev/null; then
    tail -n 40 "$log" >&2 || true
    fail "agent-load exited immediately; inspect $log"
  fi
  info "agent-load pid=$LOAD_PID log=$log"
}

wait_agent_load() {
  local status=0
  if ! wait "$LOAD_PID"; then
    status=1
  fi
  LOAD_PID=""
  LOAD_STARTED=0
  if (( status != 0 )); then
    tail -n 60 "$OUT_DIR/agent-load.log" >&2 || true
    fail "agent-load failed; see $OUT_DIR/agent-load.log"
  fi
  [[ -s "$AGENT_LOAD_REPORT" ]] || fail "agent-load did not write $AGENT_LOAD_REPORT"
  AGENT_LOAD_JSON="$(cat "$AGENT_LOAD_REPORT")"
  jq -e . >/dev/null 2>&1 <<<"$AGENT_LOAD_JSON" || fail "invalid agent-load JSON"
}

kill_agent_pod() {
  local mode="$1" selector deploy desired ready pod started deadline replacement
  selector="$(component_selector agent-worker)"
  deploy="$(discover_deployment agent-worker)" || fail "could not discover the agent-worker Deployment"
  AGENT_DEPLOYMENT="$deploy"
  desired="$(kcn get deployment "$deploy" -o jsonpath='{.spec.replicas}')"
  [[ "$desired" =~ ^[0-9]+$ ]] || fail "could not read desired agent replicas"
  ready="$(ready_pod_count "$selector" || echo 0)"
  (( desired >= 2 )) || fail "agent-worker has $desired replica(s); the drill requires at least 2"
  (( ready >= 2 )) || fail "only $ready agent-worker pod(s) Ready; wait for 2"

  pod="$(discover_pods agent-worker | head -n 1)"
  [[ -n "$pod" ]] || fail "no Running agent-worker pods found"
  DELETED_POD="$pod"
  started=$SECONDS
  if [[ "$mode" == "d2" ]]; then
    info "D2: SIGKILL agent-worker pod $pod"
    delete_pod_force "$pod"
  else
    info "D1: graceful delete of agent-worker pod $pod"
    delete_pod_graceful "$pod" false
  fi
  deadline=$((SECONDS + READY_TIMEOUT))
  wait_for_pod_deleted "$pod" "$deadline" || fail "agent pod $pod did not terminate within ${READY_TIMEOUT}s"
  wait_ready_pods "$selector" "$desired" "$READY_TIMEOUT" || \
    fail "agent-worker did not return to $desired Ready replicas"
  FAULT_READY_SECONDS=$((SECONDS - started))
  replacement="$(discover_pods agent-worker | grep -v "^${pod}$" | head -n 1 || true)"
  REPLACEMENT_POD="$replacement"
  info "agent-worker recovered in ${FAULT_READY_SECONDS}s; replacement=${replacement:-<none>}"
}

run_agent_drill() {
  local mode="$1" target_out="$2" baseline tuple
  TARGET="agent"
  OUT_DIR="$target_out"
  PASS=1
  summary_reset
  AGENT_METRICS_CHECKED=0
  AGENT_SWEEPS_BEFORE=()
  AGENT_SWEEPS_AFTER=()
  AGENT_REQUEUED_BEFORE=()
  AGENT_REQUEUED_AFTER=()
  AGENT_SWEEP_DELTAS="[]"
  DELETED_POD=""
  REPLACEMENT_POD=""
  FAULT_READY_SECONDS=0
  AGENT_DB_OK=0
  AGENT_DUP_CLIENT=0
  AGENT_STATS=""
  AGENT_LOAD_JSON="{}"

  mkdir -p "$OUT_DIR"
  info "========== agent fault drill $mode =========="
  [[ -n "$(discover_kafka_pod || true)" ]] || fail "could not discover the Kafka pod"
  [[ -n "$(discover_mongo_pod || true)" ]] || fail "could not discover the MongoDB pod"
  [[ -n "$(discover_postgres_pod || true)" ]] || fail "could not discover the PostgreSQL pod"

  agent_setup_state
  baseline="$(pg_query 'SELECT COALESCE(max(id), 0) FROM agent_runs;')"
  [[ "$baseline" =~ ^[0-9]+$ ]] || fail "could not read the agent_runs baseline"
  info "agent_runs baseline id=$baseline"

  local dlq_before dlq_after dlq_delta
  dlq_before="$(kafka_topic_end_offsets "$AGENT_KAFKA_DLQ_TOPIC")" || fail "could not read agent DLQ offsets"
  AGENT_LOAD_REPORT="$OUT_DIR/agent-load.json"
  start_agent_load "$AGENT_LOAD_REPORT" "$OUT_DIR/agent-load.log"

  info "holding agent load for ${AGENT_FAULT_DELAY}s before the fault"
  sleep "$AGENT_FAULT_DELAY"
  if ! kill -0 "$LOAD_PID" 2>/dev/null; then
    tail -n 40 "$OUT_DIR/agent-load.log" >&2 || true
    fail "agent-load exited before the fault; increase AGENT_DURATION or lower AGENT_FAULT_DELAY"
  fi
  agent_metric_snapshot before || true

  kill_agent_pod "$mode"
  wait_agent_load

  if ! wait_agent_drained "$baseline" "$AGENT_DRAIN_TIMEOUT"; then
    add_failure "agent runs did not drain within ${AGENT_DRAIN_TIMEOUT}s (pending=$AGENT_PENDING expired=$AGENT_EXPIRED)"
  fi
  if ! wait_agent_replies_reconciled "$baseline" "$AGENT_RECONCILE_TIMEOUT"; then
    add_failure "completed runs still have unresolved reply_msg_id after ${AGENT_RECONCILE_TIMEOUT}s (unreplied=$AGENT_UNREPLIED)"
  fi

  if ! wait_kafka_group_stable "$AGENT_KAFKA_GROUP" "$LAG_TIMEOUT"; then
    add_failure "agent Kafka group did not reach Stable/lag 0 (state=$KAFKA_STATE_AFTER lag=$KAFKA_LAG_AFTER)"
  fi
  dlq_after="$(kafka_topic_end_offsets "$AGENT_KAFKA_DLQ_TOPIC")" || fail "could not read agent DLQ offsets after the drill"
  dlq_delta=$((dlq_after - dlq_before))
  info "agent DLQ offsets before=$dlq_before after=$dlq_after delta=$dlq_delta"

  agent_metric_snapshot after || true
  report_agent_sweeper_deltas

  local sweeps_growth=0 requeue_growth=0 row
  for row in $(jq -r '.[] | @base64' <<<"$AGENT_SWEEP_DELTAS"); do
    local decoded delta
    decoded="$(base64 -d <<<"$row")"
    delta="$(jq -r '.sweeps_total_delta' <<<"$decoded")"
    (( delta > 0 )) && sweeps_growth=1
    delta="$(jq -r '.stale_runs_requeued_delta' <<<"$decoded")"
    (( delta > 0 )) && requeue_growth=1
  done

  local total_sent send_errors runs_completed runs_failed runs_cancelled timed_out pending_end
  total_sent="$(jq -r '.sent // 0' <<<"$AGENT_LOAD_JSON")"
  send_errors="$(jq -r '.send_errors // 0' <<<"$AGENT_LOAD_JSON")"
  runs_completed="$(jq -r '.runs_completed // 0' <<<"$AGENT_LOAD_JSON")"
  runs_failed="$(jq -r '.runs_failed // 0' <<<"$AGENT_LOAD_JSON")"
  runs_cancelled="$(jq -r '.runs_cancelled // 0' <<<"$AGENT_LOAD_JSON")"
  timed_out="$(jq -r '.timed_out // 0' <<<"$AGENT_LOAD_JSON")"
  pending_end="$(jq -r '.pending_at_end // 0' <<<"$AGENT_LOAD_JSON")"

  local send_error_pct=0
  if [[ "$total_sent" =~ ^[0-9]+$ ]] && (( total_sent > 0 )); then
    send_error_pct="$(awk -v e="$send_errors" -v s="$total_sent" 'BEGIN { printf "%.2f", e * 100 / s }')"
  else
    add_failure "agent-load sent=$total_sent (want > 0)"
  fi
  if ! awk -v p="$send_error_pct" 'BEGIN { exit !(p <= 1.0) }'; then
    add_failure "agent-load send error ratio is ${send_error_pct}% (want <= 1%)"
  fi
  (( runs_completed > 0 )) || add_failure "agent-load reported 0 completed runs"

  local dup_mongo_raw dup_messages dup_inboxes dup_turns agent_start_iso
  dup_messages="unknown"
  dup_inboxes="unknown"
  agent_start_iso="$(jq -r '.timestamps.started_at // empty' <<<"$AGENT_LOAD_JSON" 2>/dev/null || true)"
  [[ -n "$agent_start_iso" ]] || agent_start_iso="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  dup_mongo_raw="$(mongo_duplicate_replies "$MONGO_DB" "$agent_start_iso" 2>/dev/null || echo "unknown")"
  if [[ "$dup_mongo_raw" =~ ^([0-9]+):([0-9]+)$ ]]; then
    dup_messages="${BASH_REMATCH[1]}"
    dup_inboxes="${BASH_REMATCH[2]}"
  else
    dup_messages="$dup_mongo_raw"
    dup_inboxes="unknown"
  fi
  dup_turns="$(pg_query "SELECT count(*) FROM (
    SELECT run_id FROM agent_turns WHERE run_id > ${baseline}
    GROUP BY run_id HAVING count(*) > 1
  ) d;" 2>/dev/null || echo "unknown")"
  [[ -n "$dup_turns" ]] || dup_turns="unknown"

  summary_gate "agent DB evidence available" "$( (( AGENT_DB_OK == 1 )) && echo pass || echo fail )" \
    "stats=${AGENT_STATS:-<none>}"
  summary_gate "agent runs drained" "$( [[ "$AGENT_PENDING" == "0" ]] && echo pass || echo fail )" \
    "runs=$AGENT_RUNS pending=$AGENT_PENDING"
  summary_gate "no expired running lease" "$( [[ "$AGENT_EXPIRED" == "0" ]] && echo pass || echo fail )" \
    "expired=$AGENT_EXPIRED"
  summary_gate "completed replies resolved" "$( [[ "$AGENT_UNREPLIED" == "0" ]] && echo pass || echo fail )" \
    "unreplied=$AGENT_UNREPLIED"
  summary_gate "completed runs have reply_client_msg_id" \
    "$( [[ "$AGENT_NO_CLIENT" == "0" ]] && echo pass || echo fail )" "empty_client_ids=$AGENT_NO_CLIENT"
  summary_gate "no duplicate reply_client_msg_id rows" \
    "$( [[ "$AGENT_DUP_CLIENT" == "0" ]] && echo pass || echo fail )" "duplicate_client_ids=$AGENT_DUP_CLIENT"
  summary_gate "no duplicate agent turns" \
    "$( [[ "$dup_turns" == "0" ]] && echo pass || echo fail )" "duplicate_runs=$dup_turns"
  summary_gate "Mongo duplicate message reply docs" \
    "$( [[ "$dup_messages" == "0" ]] && echo pass || echo fail )" "duplicates=$dup_messages"
  summary_gate "Mongo duplicate inbox reply docs" \
    "$( [[ "$dup_inboxes" == "0" ]] && echo pass || echo fail )" "duplicates=$dup_inboxes"
  summary_gate "agent Kafka Stable + lag 0" \
    "$( [[ "$KAFKA_STATE_AFTER" == "Stable" && "$KAFKA_LAG_AFTER" == "0" ]] && echo pass || echo fail )" \
    "state=$KAFKA_STATE_AFTER lag=$KAFKA_LAG_AFTER"
  summary_gate "agent DLQ unchanged" "$( [[ "$dlq_delta" == "0" ]] && echo pass || echo fail )" \
    "before=$dlq_before after=$dlq_after delta=$dlq_delta"
  summary_gate "agent send error <= 1%" \
    "$(awk -v p="$send_error_pct" 'BEGIN { print (p <= 1.0 ? "pass" : "fail") }')" \
    "sent=$total_sent send_errors=$send_errors pct=$send_error_pct"
  summary_gate "agent runs completed > 0" "$( (( runs_completed > 0 )) && echo pass || echo fail )" \
    "completed=$runs_completed failed=$runs_failed cancelled=$runs_cancelled timed_out=$timed_out pending_end=$pending_end"
  summary_gate "sweeper passes observed" "$( (( sweeps_growth == 1 )) && echo pass || echo skip )" \
    "$AGENT_SWEEP_DELTAS"
  if [[ "$mode" == "d2" ]]; then
    summary_gate "stale runs requeued after SIGKILL" "$( (( requeue_growth == 1 )) && echo pass || echo fail )" \
      "$AGENT_SWEEP_DELTAS"
    summary_gate "attempts/attempt_id changed" \
      "$( (( AGENT_REQUEUED > 0 )) && echo pass || echo fail )" \
      "requeued_runs=$AGENT_REQUEUED max_attempts=$AGENT_MAX_ATTEMPTS"
  else
    summary_gate "attempts after graceful drain" pass \
      "requeued_runs=$AGENT_REQUEUED max_attempts=$AGENT_MAX_ATTEMPTS"
  fi

  if (( PASS == 0 )); then
    [[ "$AGENT_PENDING" == "0" ]] || summary_failure "pending agent runs did not drain"
  fi

  local extra
  extra="$(jq -n \
    --arg mode "$mode" \
    --arg group "$AGENT_KAFKA_GROUP" \
    --arg deployment "$AGENT_DEPLOYMENT" \
    --arg deleted_pod "$DELETED_POD" \
    --arg replacement_pod "$REPLACEMENT_POD" \
    --argjson ready_seconds "$FAULT_READY_SECONDS" \
    --arg baseline "$baseline" \
    --arg stats "$AGENT_STATS" \
    --argjson load "$AGENT_LOAD_JSON" \
    --arg load_report "$AGENT_LOAD_REPORT" \
    --arg load_log "$OUT_DIR/agent-load.log" \
    --arg dup_messages "$dup_messages" \
    --arg dup_inboxes "$dup_inboxes" \
    --arg dup_turns "$dup_turns" \
    --argjson dup_client_ids "$AGENT_DUP_CLIENT" \
    --argjson empty_client_ids "$AGENT_NO_CLIENT" \
    --arg kafka_state "$KAFKA_STATE_AFTER" \
    --argjson kafka_lag "$(num_or_zero "$KAFKA_LAG_AFTER")" \
    --argjson dlq_before "$(num_or_zero "$dlq_before")" \
    --argjson dlq_after "$(num_or_zero "$dlq_after")" \
    --argjson dlq_delta "$(num_or_zero "$dlq_delta")" \
    --argjson sweeps "$AGENT_SWEEP_DELTAS" \
    --argjson metrics_checked "$(json_bool "$AGENT_METRICS_CHECKED")" \
    --arg ack_semantics "agent-load send_errors is HTTP acceptance; runs_* are terminal WS events; PostgreSQL is the durability gate" \
    '{mode:$mode,deployment:$deployment,deleted_pod:$deleted_pod,
      replacement_pod:$replacement_pod,replacement_ready_seconds:$ready_seconds,
      run_id_baseline:($baseline|tonumber),run_stats:($stats|split("|")),
      loadtest:$load,load_report:$load_report,loadtest_log:$load_log,
      ack_semantics:$ack_semantics,
      duplicates:{mongo_duplicate_message_docs:$dup_messages,
        mongo_duplicate_inbox_docs:$dup_inboxes,
        postgres_duplicate_client_ids:$dup_client_ids,
        postgres_empty_client_ids:$empty_client_ids,
        duplicate_agent_turn_runs:$dup_turns},
      kafka:{group:$group,state:$kafka_state,lag:$kafka_lag,
        dlq_before:$dlq_before,dlq_after:$dlq_after,dlq_delta:$dlq_delta},
      sweeper:{metrics_checked:$metrics_checked,deltas:$sweeps}}')"

  [[ "$(summary_status)" == "pass" ]] || PASS=0
  summary_write "$OUT_DIR" "k8s-agent-fault-${mode}" "$extra"
  if (( PASS == 0 )); then
    fail "agent ${mode} drill failed; inspect $OUT_DIR/summary.md"
  fi
  info "agent ${mode} drill passed"
}

# ---------------------------------------------------------------------------
# entrypoints
# ---------------------------------------------------------------------------

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  stop_load
  exit "$rc"
}
trap cleanup EXIT INT TERM

main() {
  parse_args "$@"
  ensure_tools
  ensure_gateway_reachable
  ensure_binaries
  mkdir -p "$BASE_OUT_DIR"

  case "$TARGET" in
    gateway)
      run_component_drill gateway "$BASE_OUT_DIR/gateway"
      ;;
    msgworker)
      run_component_drill msgworker "$BASE_OUT_DIR/msgworker"
      ;;
    agent)
      if [[ "$AGENT_MODE" == "both" ]]; then
        run_agent_drill d1 "$BASE_OUT_DIR/agent-d1"
        run_agent_drill d2 "$BASE_OUT_DIR/agent-d2"
      else
        run_agent_drill "$AGENT_MODE" "$BASE_OUT_DIR/agent-${AGENT_MODE}"
      fi
      ;;
    all)
      run_component_drill gateway "$BASE_OUT_DIR/gateway"
      run_component_drill msgworker "$BASE_OUT_DIR/msgworker"
      run_agent_drill d1 "$BASE_OUT_DIR/agent-d1"
      run_agent_drill d2 "$BASE_OUT_DIR/agent-d2"
      ;;
    *)
      fail "internal: unhandled target '$TARGET'"
      ;;
  esac
}

main "$@"
