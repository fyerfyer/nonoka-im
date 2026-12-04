#!/usr/bin/env bash
#
# k8s-fault.sh — run a gateway or msgworker pod-kill drill against the kind
# Kubernetes lab, with a real SDK load generator and evidence-based gates.
#
# It never fabricates a result: every gate comes from the loadtest JSON,
# MongoDB documents created after the run started, the Kafka consumer-group
# CLI, pod readiness and (when reachable) Prometheus counters.
#
# Chart selectors
#   The script expects the Helm chart to label app pods with:
#     app.kubernetes.io/name=nonoka-im
#     app.kubernetes.io/component=gateway | msgworker
#   If that selector finds no Running pods it falls back to
#     app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=<component>
#   and then to `app.kubernetes.io/name=nonoka-im` plus a pod-name match.
#   Override GATEWAY_SELECTOR / MSGWORKER_SELECTOR if the chart differs.
#
# Gates
#   gateway:   replacement ready, reconnects > 0, ACK ratio >= 99%,
#              Mongo persisted docs >= ACKed sends, no surviving gateway's
#              nonoka_gateway_shutdown_timeout_total increased (when /metrics
#              is reachable).
#   msgworker: replacement ready, Kafka group Stable and lag 0,
#              Mongo persisted docs >= ACKed sends, DLQ end offsets unchanged
#              (and the msgworker DLQ metric delta is 0 when reachable).
#
# Environment:
#   CLUSTER_NAME         kind cluster name                       (nonoka)
#   KUBE_CONTEXT         kubectl context                         (kind-<cluster>)
#   NAMESPACE            Kubernetes namespace                     (nonoka)
#   RELEASE              Helm release name                        (nonoka)
#   BASE_URL             host HTTP endpoint                       (http://127.0.0.1:18000)
#   WS_URL               host WebSocket endpoint                  (ws://127.0.0.1:18000/ws)
#   USERS                SDK users                                (40)
#   RATE                 messages/s/user                          (1)
#   DURATION             measured window                          (120s)
#   COOLDOWN             post-window drain                         (10s)
#   WARMUP               pre-window warmup                         (5s)
#   FAULT_DELAY          seconds after start before the pod kill  (30)
#   FAULT_DELAY is intentionally shorter than DURATION; the load generator
#   must still be sending when the pod disappears.
#   OUT_DIR              report directory                         (test/loadtest/reports/k8s-fault-<ts>)
#   BIN                  loadtest binary                          (<repo>/bin/loadtest)
#   GATEWAY_SELECTOR     pod label selector override
#   MSGWORKER_SELECTOR   pod label selector override
#   KAFKA_POD            explicit Kafka pod (default label discovery)
#   MONGO_POD            explicit MongoDB pod (default label discovery)
#   KAFKA_BOOTSTRAP      broker address used inside Kafka pod    (localhost:9092)
#   KAFKA_GROUP          consumer group                          (msgworker-group)
#   KAFKA_TOPIC          IM topic                                (im-messages)
#   KAFKA_DLQ_TOPIC      IM DLQ topic                            (im-messages-dlq)
#   MONGO_DB             MongoDB database                        (nonoka_im)
#   LAG_TIMEOUT          seconds to wait for lag 0               (240)
#   MONGO_TIMEOUT        seconds to wait for persisted docs      (120)
#   READY_TIMEOUT        seconds to wait for replacement/ready   (300)
#   METRICS_TOKEN        optional OBSERVABILITY_METRICS_TOKEN
#   SETUP_CONCURRENCY    token setup concurrency                 (5)
#
# Output:
#   <OUT_DIR>/<gateway|msgworker>.json   loadtest report
#   <OUT_DIR>/loadtest.log               loadtest stdout/stderr
#   <OUT_DIR>/tokens-<users>.csv         generated tokens (never printed)
#   <OUT_DIR>/metrics/...                raw Prometheus snapshots
#   <OUT_DIR>/summary.json / summary.md  gate result and evidence
#
# Usage:
#   ./scripts/k8s-fault.sh gateway
#   ./scripts/k8s-fault.sh msgworker
#   ./scripts/k8s-fault.sh gateway all     # run gateway then msgworker
#   ./scripts/k8s-fault.sh all
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

CLUSTER_NAME="${CLUSTER_NAME:-nonoka}"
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
BASE_OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/k8s-fault-$(date +%Y%m%d-%H%M%S)}"
TOKENS_FILE="${TOKENS_FILE:-$BASE_OUT_DIR/tokens-${USERS}.csv}"

GATEWAY_SELECTOR="${GATEWAY_SELECTOR:-app.kubernetes.io/name=nonoka-im,app.kubernetes.io/component=gateway}"
MSGWORKER_SELECTOR="${MSGWORKER_SELECTOR:-app.kubernetes.io/name=nonoka-im,app.kubernetes.io/component=msgworker}"

KAFKA_POD="${KAFKA_POD:-}"
MONGO_POD="${MONGO_POD:-}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
KAFKA_GROUP="${KAFKA_GROUP:-msgworker-group}"
KAFKA_TOPIC="${KAFKA_TOPIC:-im-messages}"
KAFKA_DLQ_TOPIC="${KAFKA_DLQ_TOPIC:-im-messages-dlq}"
MONGO_DB="${MONGO_DB:-nonoka_im}"
LAG_TIMEOUT="${LAG_TIMEOUT:-240}"
MONGO_TIMEOUT="${MONGO_TIMEOUT:-120}"
READY_TIMEOUT="${READY_TIMEOUT:-300}"
METRICS_TOKEN="${METRICS_TOKEN:-}"
SETUP_CONCURRENCY="${SETUP_CONCURRENCY:-5}"

TARGET=""
RUN_ALL=0
OUT_DIR=""
LOAD_PID=""
LOAD_STARTED=0
LOAD_START_ISO=""
PASS=1
FAILURES=()
METRICS_CHECKED=0
GATEWAY_DEPLOYMENT=""
MSGWORKER_DEPLOYMENT=""
DELETED_POD=""
REPLACEMENT_POD=""
FAULT_READY_SECONDS=0
FAULT_STARTED_AT=0
LOAD_REPORT=""
KAFKA_LAG_AFTER="unknown"
KAFKA_STATE_AFTER="unknown"
DLQ_BEFORE="unknown"
DLQ_AFTER="unknown"
DLQ_DELTA="unknown"
MONGO_COUNT="unknown"
MONGO_OK=0
LOAD_JSON="{}"

declare -A GW_SHUTDOWN_BEFORE=()
declare -A GW_SHUTDOWN_AFTER=()
declare -A MW_DLQ_BEFORE=()
declare -A MW_DLQ_AFTER=()

info() { echo "==> $*" >&2; }
warn() { echo "WARN: $*" >&2; }
fail() { echo "ERROR: $*" >&2; exit 1; }

usage() {
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'
}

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

parse_args() {
  while (( $# > 0 )); do
    case "$1" in
      gateway|msgworker)
        if [[ -n "$TARGET" ]]; then
          fail "only one target may be selected (or use 'all')"
        fi
        TARGET="$1"
        ;;
      all)
        RUN_ALL=1
        TARGET="all"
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
  if [[ -z "$TARGET" ]]; then
    fail "target is required: gateway, msgworker or all"
  fi
  if [[ "$TARGET" == "gateway" && "$RUN_ALL" == "1" ]]; then
    RUN_ALL=1
  fi
}

kc() {
  kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" "$@"
}

ensure_tools() {
  local tool
  for tool in kubectl jq curl go awk; do
    command -v "$tool" >/dev/null 2>&1 || fail "$tool is required in PATH"
  done
  for item in USERS FAULT_DELAY LAG_TIMEOUT MONGO_TIMEOUT READY_TIMEOUT SETUP_CONCURRENCY; do
    [[ "${!item}" =~ ^[0-9]+$ ]] || fail "$item must be an integer (got '${!item}')"
  done
  kc get namespace "$NAMESPACE" >/dev/null 2>&1 || fail "namespace '$NAMESPACE' not found; run make k8s-kind-up first"
}

ensure_loadtest_binary() {
  # Always rebuild (the Go build cache makes this cheap). A stale binary is
  # especially dangerous here because reconnect metrics live in the harness.
  info "Building $BIN"
  mkdir -p "$(dirname -- "$BIN")"
  (cd "$ROOT" && go build -o "$BIN" ./test/loadtest) || fail "failed to build ./test/loadtest"
}

ensure_gateway_reachable() {
  local health="${BASE_URL%/}/healthz"
  curl -fsS --max-time 5 "$health" >/dev/null 2>&1 || \
    fail "gateway is not reachable at $health; run make k8s-kind-up or check the gateway Service/NodePort"
}

pods_for_selector() {
  local selector="$1"
  kc get pods -l "$selector" --field-selector=status.phase=Running \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null || true
}

discover_pods() {
  local component="$1" selector pods
  case "$component" in
    gateway) selector="$GATEWAY_SELECTOR" ;;
    msgworker) selector="$MSGWORKER_SELECTOR" ;;
    *) fail "unknown component '$component'" ;;
  esac

  pods="$(pods_for_selector "$selector")"
  if [[ -n "$pods" ]]; then
    printf '%s\n' "$pods"
    return 0
  fi

  selector="app.kubernetes.io/instance=${RELEASE},app.kubernetes.io/component=${component}"
  pods="$(pods_for_selector "$selector")"
  if [[ -n "$pods" ]]; then
    warn "primary selector found no pods; using fallback selector '$selector'"
    printf '%s\n' "$pods"
    return 0
  fi

  pods="$(kc get pods -l 'app.kubernetes.io/name=nonoka-im' -o json 2>/dev/null |
    jq -r --arg c "$component" '
      .items[]
      | select(.metadata.deletionTimestamp == null)
      | select(.status.phase == "Running")
      | select(.metadata.name | test($c))
      | .metadata.name' || true)"
  if [[ -n "$pods" ]]; then
    warn "component labels did not match; discovered '$component' pods by name"
    printf '%s\n' "$pods"
    return 0
  fi
  return 1
}

discover_deployment() {
  local component="$1" selector name
  case "$component" in
    gateway) selector="$GATEWAY_SELECTOR" ;;
    msgworker) selector="$MSGWORKER_SELECTOR" ;;
    *) fail "unknown component '$component'" ;;
  esac

  name="$(kc get deployment -l "$selector" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  if [[ -z "$name" ]]; then
    name="$(kc get deployment -o json 2>/dev/null |
      jq -r --arg c "$component" '.items[] | select(.metadata.name | test($c)) | .metadata.name' |
      head -n 1 || true)"
  fi
  [[ -n "$name" ]] || fail "could not discover the $component Deployment"
  printf '%s' "$name"
}

ready_pod_count() {
  local selector="$1"
  kc get pods -l "$selector" -o json 2>/dev/null |
    jq '[.items[]
      | select(.metadata.deletionTimestamp == null)
      | select(.status.phase == "Running")
      | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))]
      | length'
}

wait_for_ready_replicas() {
  local component="$1" selector="$2" desired="$3" deadline="$4"
  local ready
  while :; do
    ready="$(ready_pod_count "$selector" 2>/dev/null || echo 0)"
    if [[ "$ready" =~ ^[0-9]+$ ]] && (( ready >= desired )); then
      return 0
    fi
    if (( SECONDS >= deadline )); then
      kc get pods -o wide >&2 || true
      return 1
    fi
    sleep 2
  done
}

wait_for_pod_deleted() {
  local pod="$1" deadline="$2"
  while kc get pod "$pod" >/dev/null 2>&1; do
    if (( SECONDS >= deadline )); then
      fail "pod $pod did not terminate within ${READY_TIMEOUT}s"
    fi
    sleep 2
  done
}

delete_one_pod() {
  local component="$1"
  local selector deploy desired ready pods pod deadline replacement

  case "$component" in
    gateway) selector="$GATEWAY_SELECTOR" ;;
    msgworker) selector="$MSGWORKER_SELECTOR" ;;
    *) fail "unknown component '$component'" ;;
  esac

  deploy="$(discover_deployment "$component")"
  desired="$(kc get deployment "$deploy" -o jsonpath='{.spec.replicas}')"
  [[ "$desired" =~ ^[0-9]+$ ]] || fail "could not read desired replicas for Deployment $deploy"
  ready="$(ready_pod_count "$selector" || echo 0)"
  if (( ready < 1 )); then
    fail "no Ready $component pods; cannot run the drill"
  fi
  if [[ "$component" == "gateway" ]] && (( desired < 2 )); then
    fail "gateway has $desired replica(s); the fault drill requires at least 2. Run make k8s-kind-up (it scales to 2)"
  fi
  if [[ "$component" == "gateway" ]] && (( ready < 2 )); then
    fail "only $ready gateway pod(s) Ready; wait for 2 before the drill"
  fi

  pods="$(discover_pods "$component")" || fail "no Running $component pods found"
  pod="$(printf '%s\n' "$pods" | head -n 1)"
  [[ -n "$pod" ]] || fail "could not choose a $component pod to delete"

  info "Selected $component pod: $pod (deployment=$deploy desired=$desired ready=$ready)"
  DELETED_POD="$pod"
  FAULT_STARTED_AT=$SECONDS
  info "Deleting pod $pod"
  kc delete pod "$pod" --wait=false >/dev/null
  deadline=$((SECONDS + READY_TIMEOUT))
  wait_for_pod_deleted "$pod" "$deadline"

  if ! wait_for_ready_replicas "$component" "$selector" "$desired" "$deadline"; then
    fail "$component did not return to $desired Ready replica(s) within ${READY_TIMEOUT}s"
  fi
  FAULT_READY_SECONDS=$((SECONDS - FAULT_STARTED_AT))

  replacement="$(discover_pods "$component" | grep -v "^${pod}$" | head -n 1 || true)"
  REPLACEMENT_POD="$replacement"
  info "$component recovered in ${FAULT_READY_SECONDS}s; replacement pod: ${replacement:-<same-name-recreated>}"
}

start_load() {
  mkdir -p "$OUT_DIR"
  LOAD_REPORT="$OUT_DIR/${TARGET}.json"
  LOAD_START_ISO="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  info "Starting SDK load: users=$USERS rate=$RATE duration=$DURATION warmup=$WARMUP cooldown=$COOLDOWN"
  "$BIN" \
    -mode sdk \
    -users "$USERS" \
    -msg-rate "$RATE" \
    -warmup "$WARMUP" \
    -duration "$DURATION" \
    -cooldown "$COOLDOWN" \
    -gateways "$WS_URL" \
    -base-url "$BASE_URL" \
    -tokens-file "$TOKENS_FILE" \
    -out "$LOAD_REPORT" \
    >"$OUT_DIR/loadtest.log" 2>&1 &
  LOAD_PID=$!
  LOAD_STARTED=1
  sleep 1
  if ! kill -0 "$LOAD_PID" 2>/dev/null; then
    tail -n 40 "$OUT_DIR/loadtest.log" >&2 || true
    fail "load generator exited immediately; inspect $OUT_DIR/loadtest.log"
  fi
  info "Load generator pid=$LOAD_PID log=$OUT_DIR/loadtest.log"
}

wait_load() {
  local status=0
  (( LOAD_STARTED == 1 )) || return 0
  info "Waiting for load generator to finish"
  if ! wait "$LOAD_PID"; then
    status=1
  fi
  LOAD_PID=""
  LOAD_STARTED=0
  if (( status != 0 )); then
    tail -n 60 "$OUT_DIR/loadtest.log" >&2 || true
    fail "load generator failed; see $OUT_DIR/loadtest.log"
  fi
  [[ -s "$LOAD_REPORT" ]] || fail "load generator did not write $LOAD_REPORT"
  LOAD_JSON="$(cat "$LOAD_REPORT")"
  if ! jq -e . >/dev/null 2>&1 <<<"$LOAD_JSON"; then
    fail "load report $LOAD_REPORT is not valid JSON"
  fi
}

setup_tokens() {
  mkdir -p "$OUT_DIR"
  if [[ -s "$TOKENS_FILE" ]]; then
    info "Reusing token file $TOKENS_FILE"
    return 0
  fi
  info "Registering/logging in $USERS users (outside the measured window)"
  if ! "$BIN" \
    -setup-only \
    -users "$USERS" \
    -setup-concurrency "$SETUP_CONCURRENCY" \
    -base-url "$BASE_URL" \
    -timeout 10s \
    -tokens-out "$TOKENS_FILE" \
    >>"$OUT_DIR/token-setup.log" 2>&1; then
    tail -n 40 "$OUT_DIR/token-setup.log" >&2 || true
    fail "token setup failed; is the gateway API at $BASE_URL reachable?"
  fi
}

pod_metrics() {
  local pod="$1" port="$2" path="$3" outfile="$4"
  local -a args=(exec "$pod" -- wget -qO- "http://127.0.0.1:${port}${path}")
  if [[ -n "$METRICS_TOKEN" ]]; then
    args=(exec "$pod" -- wget -qO- --header="Authorization: Bearer ${METRICS_TOKEN}" "http://127.0.0.1:${port}${path}")
  fi
  kc "${args[@]}" >"$outfile" 2>/dev/null || return 1
  [[ -s "$outfile" ]]
}

metric_from_file() {
  local file="$1" metric="$2"
  if ! grep -qE "^${metric}([[:space:]]|$)" "$file" 2>/dev/null; then
    return 1
  fi
  awk -v m="$metric" '$1 == m { sum += $2 } END { printf "%.0f\n", sum + 0 }' "$file"
}

capture_metrics() {
  local component="$1" phase="$2" selector port dir pod value
  case "$component" in
    gateway) selector="$GATEWAY_SELECTOR"; port=8000 ;;
    msgworker) selector="$MSGWORKER_SELECTOR"; port=18001 ;;
    *) fail "unknown metrics component '$component'" ;;
  esac
  dir="$OUT_DIR/metrics/${component}-${phase}"
  mkdir -p "$dir"
  while IFS= read -r pod; do
    [[ -n "$pod" ]] || continue
    if pod_metrics "$pod" "$port" /metrics "$dir/${pod}.prom"; then
      if [[ "$component" == "gateway" ]]; then
        value="$(metric_from_file "$dir/${pod}.prom" nonoka_gateway_shutdown_timeout_total || true)"
        if [[ -n "$value" ]]; then
          if [[ "$phase" == "before" ]]; then GW_SHUTDOWN_BEFORE["$pod"]="$value"; else GW_SHUTDOWN_AFTER["$pod"]="$value"; fi
        fi
      else
        value="$(metric_from_file "$dir/${pod}.prom" nonoka_msgworker_kafka_dlq_total || true)"
        if [[ -n "$value" ]]; then
          if [[ "$phase" == "before" ]]; then MW_DLQ_BEFORE["$pod"]="$value"; else MW_DLQ_AFTER["$pod"]="$value"; fi
        fi
      fi
    else
      warn "could not capture /metrics from $component pod $pod ($phase)"
      rm -f "$dir/${pod}.prom"
    fi
  done < <(discover_pods "$component" 2>/dev/null || true)
  if compgen -G "$dir/*.prom" >/dev/null 2>&1; then
    if [[ "$phase" == "before" || "$phase" == "after" ]]; then
      METRICS_CHECKED=1
    fi
    return 0
  fi
  return 1
}

discover_kafka_pod() {
  if [[ -n "$KAFKA_POD" ]]; then
    printf '%s' "$KAFKA_POD"
    return 0
  fi
  kc get pods -l 'app.kubernetes.io/name=kafka' --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

kafka_exec() {
  [[ -n "$KAFKA_POD" ]] || fail "no Kafka pod discovered; set KAFKA_POD"
  kc exec "$KAFKA_POD" -- "$@"
}

group_describe() {
  kafka_exec /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$KAFKA_BOOTSTRAP" --describe --group "$KAFKA_GROUP"
}

group_state() {
  kafka_exec /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$KAFKA_BOOTSTRAP" --describe --group "$KAFKA_GROUP" --state 2>/dev/null |
    awk '
      /^GROUP[[:space:]]/ {
        for (i = 1; i <= NF; i++) if ($i == "STATE") col = i
        next
      }
      col > 0 && $col != "" { print $col; exit }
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

dlq_offsets() {
  local out
  if out="$(kafka_exec /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$KAFKA_DLQ_TOPIC" --time -1 2>&1)"; then
    printf '%s\n' "$out" | awk -F: '{ sum += $3 } END { print sum + 0 }'
    return 0
  fi
  if grep -qiE 'does not exist|UnknownTopicOrPartition|UNKNOWN_TOPIC_OR_PARTITION' <<<"$out"; then
    echo 0
    return 0
  fi
  printf '%s\n' "$out" >&2
  return 1
}

wait_for_kafka_lag_zero() {
  local deadline out lag state
  deadline=$((SECONDS + LAG_TIMEOUT))
  KAFKA_STATE_AFTER="unknown"
  KAFKA_LAG_AFTER="unknown"
  info "Waiting for Kafka group '$KAFKA_GROUP' to be Stable with lag 0 (timeout=${LAG_TIMEOUT}s)"
  while :; do
    if out="$(group_describe 2>/dev/null)"; then
      lag="$(printf '%s\n' "$out" | group_lag_total)"
      state="$(group_state 2>/dev/null || true)"
      KAFKA_LAG_AFTER="$lag"
      [[ -n "$state" ]] && KAFKA_STATE_AFTER="$state"
      if [[ "$lag" == "0" && "$state" == "Stable" ]]; then
        info "Kafka group is Stable with lag 0"
        return 0
      fi
    fi
    if (( SECONDS >= deadline )); then
      warn "Kafka group did not reach Stable/lag 0 within ${LAG_TIMEOUT}s (state=$KAFKA_STATE_AFTER lag=$KAFKA_LAG_AFTER)"
      return 1
    fi
    sleep 2
  done
}

discover_mongo_pod() {
  if [[ -n "$MONGO_POD" ]]; then
    printf '%s' "$MONGO_POD"
    return 0
  fi
  kc get pods -l 'app.kubernetes.io/name=mongo' --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

mongo_persisted_since() {
  local since="$1"
  [[ -n "$MONGO_POD" ]] || fail "no MongoDB pod discovered; set MONGO_POD"
  kc exec "$MONGO_POD" -- mongosh "$MONGO_DB" --quiet --eval "
    const since = new Date('${since}');
    const d = db.getSiblingDB('${MONGO_DB}');
    print(
      d.getCollection('messages').countDocuments({created_at: {\$gte: since}}) +
      d.getCollection('inboxes').countDocuments({created_at: {\$gte: since}}) +
      d.getCollection('mention_inboxes').countDocuments({created_at: {\$gte: since}})
    );
  " 2>/dev/null | tail -n 1 | tr -d '[:space:]'
}

wait_for_mongo_persisted() {
  local target="$1" deadline count
  deadline=$((SECONDS + MONGO_TIMEOUT))
  info "Waiting for MongoDB persisted docs since $LOAD_START_ISO to reach ACKed sends ($target)"
  while :; do
    count="$(mongo_persisted_since "$LOAD_START_ISO" 2>/dev/null || true)"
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

evaluate_loadtest_gates() {
  local total_sent total_acked ack_pct reconnects
  total_sent="$(jq -r '.total_sent // 0' <<<"$LOAD_JSON")"
  total_acked="$(jq -r '.total_acked // 0' <<<"$LOAD_JSON")"
  reconnects="$(jq -r '.reconnects // 0' <<<"$LOAD_JSON")"

  if ! [[ "$total_sent" =~ ^[0-9]+$ ]] || (( total_sent <= 0 )); then
    add_failure "loadtest total_sent is $total_sent (want > 0)"
  fi
  if ! [[ "$total_acked" =~ ^[0-9]+$ ]]; then
    add_failure "loadtest total_acked is not an integer"
    total_acked=0
  fi
  ack_pct="$(awk -v a="$total_acked" -v s="$total_sent" 'BEGIN { if (s <= 0) print 0; else printf "%.2f", a * 100 / s }')"
  if ! awk -v p="$ack_pct" 'BEGIN { exit !(p >= 99.0) }'; then
    add_failure "ACK ratio is ${ack_pct}% (want >= 99%)"
  fi
  if [[ "$TARGET" == "gateway" ]]; then
    if ! [[ "$reconnects" =~ ^[0-9]+$ ]] || (( reconnects <= 0 )); then
      add_failure "loadtest reconnects is $reconnects (want > 0; the gateway kill must force SDK reconnects)"
    fi
  fi
}

evaluate_gateway_metrics() {
  local pod before after
  if (( METRICS_CHECKED == 0 )); then
    warn "gateway /metrics was not reachable; skipping shutdown_timeout check"
    return 0
  fi
  for pod in "${!GW_SHUTDOWN_BEFORE[@]}"; do
    before="${GW_SHUTDOWN_BEFORE[$pod]}"
    if [[ -z "${GW_SHUTDOWN_AFTER[$pod]:-}" ]]; then
      # The killed pod's counters disappear with it. The surviving gateway is
      # the meaningful check; do not pretend the deleted pod was observed.
      continue
    fi
    after="${GW_SHUTDOWN_AFTER[$pod]}"
    if awk -v a="$after" -v b="$before" 'BEGIN { exit !(a > b) }'; then
      add_failure "gateway pod $pod shutdown_timeout_total increased ($before -> $after); drain exceeded the shutdown deadline"
    fi
  done
}

evaluate_msgworker_metrics() {
  local pod before after
  if (( METRICS_CHECKED == 0 )); then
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

write_summary() {
  local status="pass"
  (( PASS == 1 )) || status="fail"
  local failures_json='[]'
  if (( ${#FAILURES[@]} > 0 )); then
    failures_json="$(printf '%s\n' "${FAILURES[@]}" | jq -R . | jq -s .)"
  fi

  local total_sent total_acked ack_pct reconnects send_failures
  total_sent="$(jq -r '.total_sent // 0' <<<"$LOAD_JSON")"
  total_acked="$(jq -r '.total_acked // 0' <<<"$LOAD_JSON")"
  reconnects="$(jq -r '.reconnects // 0' <<<"$LOAD_JSON")"
  send_failures="$(jq -r '.send_failures // 0' <<<"$LOAD_JSON")"
  ack_pct="$(awk -v a="$total_acked" -v s="$total_sent" 'BEGIN { if (s <= 0) print 0; else printf "%.2f", a * 100 / s }')"

  jq -n \
    --arg scenario "k8s-${TARGET}-fault" \
    --arg status "$status" \
    --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --arg out_dir "$OUT_DIR" \
    --arg namespace "$NAMESPACE" \
    --arg release "$RELEASE" \
    --arg target "$TARGET" \
    --arg deployment "$([[ "$TARGET" == "gateway" ]] && echo "$GATEWAY_DEPLOYMENT" || echo "$MSGWORKER_DEPLOYMENT")" \
    --arg deleted_pod "$DELETED_POD" \
    --arg replacement_pod "$REPLACEMENT_POD" \
    --arg start_iso "$LOAD_START_ISO" \
    --arg kafka_lag "$([[ "$KAFKA_LAG_AFTER" =~ ^[0-9]+$ ]] && echo "$KAFKA_LAG_AFTER" || echo -1)" \
    --arg kafka_state "$KAFKA_STATE_AFTER" \
    --arg dlq_before "$([[ "$DLQ_BEFORE" =~ ^[0-9]+$ ]] && echo "$DLQ_BEFORE" || echo -1)" \
    --arg dlq_after "$([[ "$DLQ_AFTER" =~ ^[0-9]+$ ]] && echo "$DLQ_AFTER" || echo -1)" \
    --arg dlq_delta "$([[ "$DLQ_DELTA" =~ ^-?[0-9]+$ ]] && echo "$DLQ_DELTA" || echo -1)" \
    --argjson ready_seconds "$(num_or_zero "$FAULT_READY_SECONDS")" \
    --argjson users "$(num_or_zero "$USERS")" \
    --argjson rate "$(num_or_zero "$RATE")" \
    --argjson total_sent "$(num_or_zero "$total_sent")" \
    --argjson total_acked "$(num_or_zero "$total_acked")" \
    --argjson ack_ratio_pct "$(num_or_zero "$ack_pct")" \
    --argjson reconnects "$(num_or_zero "$reconnects")" \
    --argjson send_failures "$(num_or_zero "$send_failures")" \
    --argjson mongo_count "$([[ "$MONGO_COUNT" =~ ^[0-9]+$ ]] && echo "$MONGO_COUNT" || echo -1)" \
    --argjson mongo_ok "$(json_bool "$MONGO_OK")" \
    --argjson metrics_checked "$(json_bool "$METRICS_CHECKED")" \
    --arg load_report "$LOAD_REPORT" \
    --arg load_log "$OUT_DIR/loadtest.log" \
    --argjson failures "$failures_json" \
    '{
      scenario: $scenario,
      status: $status,
      generated_at: $generated_at,
      out_dir: $out_dir,
      fault: {
        target: $target,
        namespace: $namespace,
        release: $release,
        deployment: $deployment,
        deleted_pod: $deleted_pod,
        replacement_pod: $replacement_pod,
        replacement_ready_seconds: $ready_seconds
      },
      loadtest: {
        users: $users,
        msg_rate_per_user: $rate,
        total_sent: $total_sent,
        total_acked: $total_acked,
        ack_ratio_pct: $ack_ratio_pct,
        reconnects: $reconnects,
        send_failures: $send_failures
      },
      persistence: {
        started_at: $start_iso,
        mongo_docs_since_start: $mongo_count,
        at_least_acked: $mongo_ok
      },
      kafka: {
        lag_after: ($kafka_lag | tonumber),
        state_after: $kafka_state,
        dlq_offsets_before: ($dlq_before | tonumber),
        dlq_offsets_after: ($dlq_after | tonumber),
        dlq_delta: ($dlq_delta | tonumber)
      },
      evidence: {
        metrics_checked: $metrics_checked,
        loadtest_report: $load_report,
        loadtest_log: $load_log
      },
      gates: {
        replacement_ready: true,
        reconnects_positive: (if $target == "gateway" then ($reconnects > 0) else null end),
        ack_ratio_ge_99: ($ack_ratio_pct >= 99),
        mongo_at_least_acked: $mongo_ok,
        kafka_lag_zero: (if $target == "msgworker" then (($kafka_lag | tonumber) == 0) else null end),
        dlq_unchanged: (if $target == "msgworker" then (($dlq_delta | tonumber) == 0) else null end)
      },
      failures: $failures
    }' \
    >"$OUT_DIR/summary.json"

  {
    echo "# Kubernetes ${TARGET} fault drill"
    echo
    echo "- Status: **$status**"
    echo "- Generated: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "- Namespace/release: \`$NAMESPACE\` / \`$RELEASE\`"
    echo "- Deleted pod: \`$DELETED_POD\`"
    echo "- Replacement pod: \`${REPLACEMENT_POD:-<recreated with the same name>}\`"
    echo "- Replacement ready: ${FAULT_READY_SECONDS}s"
    echo "- Load: users=$USERS rate=$RATE/s sent=$total_sent ACKed=$total_acked (${ack_pct}%) reconnects=$reconnects"
    echo "- Mongo docs since load start: $MONGO_COUNT (ACKed=$total_acked)"
    if [[ "$TARGET" == "msgworker" ]]; then
      echo "- Kafka group: state=$KAFKA_STATE_AFTER lag=$KAFKA_LAG_AFTER"
      echo "- DLQ end-offset delta: $DLQ_DELTA (before=$DLQ_BEFORE after=$DLQ_AFTER)"
    fi
    echo "- Metrics checked: $([[ "$METRICS_CHECKED" == "1" ]] && echo yes || echo no)"
    echo
    echo "## Gates"
    echo
    echo "| Gate | Result |"
    echo "| --- | --- |"
    echo "| Replacement ready | PASS |"
    if [[ "$TARGET" == "gateway" ]]; then
      printf '| SDK reconnects > 0 | %s |\n' "$( (( reconnects > 0 )) && echo PASS || echo FAIL )"
    fi
    printf '| ACK ratio >= 99%% | %s |\n' "$(awk -v p="$ack_pct" 'BEGIN { print (p >= 99 ? "PASS" : "FAIL") }')"
    printf '| Mongo docs >= ACKed sends | %s |\n' "$( (( MONGO_OK == 1 )) && echo PASS || echo FAIL )"
    if [[ "$TARGET" == "msgworker" ]]; then
      printf '| Kafka Stable + lag 0 | %s |\n' "$( [[ "$KAFKA_STATE_AFTER" == "Stable" && "$KAFKA_LAG_AFTER" == "0" ]] && echo PASS || echo FAIL )"
      printf '| DLQ unchanged | %s |\n' "$( [[ "$DLQ_DELTA" == "0" ]] && echo PASS || echo FAIL )"
    fi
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
    echo "Raw loadtest: [\`${LOAD_REPORT#"$OUT_DIR/"}\`](${LOAD_REPORT#"$OUT_DIR/"})"
    echo
    echo "Metrics snapshots: \`$OUT_DIR/metrics/\`."
  } >"$OUT_DIR/summary.md"

  info "Summary JSON: $OUT_DIR/summary.json"
  info "Summary Markdown: $OUT_DIR/summary.md"
}

run_target() {
  local target="$1" target_out="$2" deadline
  TARGET="$target"
  OUT_DIR="$target_out"
  PASS=1
  FAILURES=()
  METRICS_CHECKED=0
  GW_SHUTDOWN_BEFORE=()
  GW_SHUTDOWN_AFTER=()
  MW_DLQ_BEFORE=()
  MW_DLQ_AFTER=()
  DELETED_POD=""
  REPLACEMENT_POD=""
  FAULT_READY_SECONDS=0
  KAFKA_LAG_AFTER="unknown"
  KAFKA_STATE_AFTER="unknown"
  DLQ_BEFORE="unknown"
  DLQ_AFTER="unknown"
  DLQ_DELTA="unknown"
  MONGO_COUNT="unknown"
  MONGO_OK=0
  LOAD_JSON="{}"

  mkdir -p "$OUT_DIR"
  info "========== ${target} fault drill =========="

  if [[ "$target" == "gateway" ]]; then
    GATEWAY_DEPLOYMENT="$(discover_deployment gateway)"
  else
    MSGWORKER_DEPLOYMENT="$(discover_deployment msgworker)"
  fi

  if [[ -z "$KAFKA_POD" ]]; then
    KAFKA_POD="$(discover_kafka_pod || true)"
  fi
  [[ -n "$KAFKA_POD" ]] || fail "could not discover the Kafka pod; set KAFKA_POD"
  if [[ -z "$MONGO_POD" ]]; then
    MONGO_POD="$(discover_mongo_pod || true)"
  fi
  [[ -n "$MONGO_POD" ]] || fail "could not discover the MongoDB pod; set MONGO_POD"
  info "Kafka pod=$KAFKA_POD Mongo pod=$MONGO_POD"

  DLQ_BEFORE="$(dlq_offsets)" || fail "could not read DLQ end offsets before the drill"
  info "DLQ end offsets before: $DLQ_BEFORE"

  setup_tokens
  start_load

  info "Holding load for ${FAULT_DELAY}s before the fault"
  sleep "$FAULT_DELAY"
  if ! kill -0 "$LOAD_PID" 2>/dev/null; then
    tail -n 40 "$OUT_DIR/loadtest.log" >&2 || true
    fail "load generator exited before the fault; increase DURATION or lower FAULT_DELAY"
  fi

  if [[ "$target" == "gateway" ]]; then
    capture_metrics gateway before || true
  else
    capture_metrics msgworker before || true
  fi

  delete_one_pod "$target"
  wait_load

  if ! wait_for_kafka_lag_zero; then
    if [[ "$target" == "msgworker" ]]; then
      add_failure "Kafka group did not reach Stable/lag 0 within ${LAG_TIMEOUT}s"
    else
      warn "Kafka group did not reach Stable/lag 0 (gateway drill gate uses Mongo persistence)"
    fi
  fi

  DLQ_AFTER="$(dlq_offsets)" || fail "could not read DLQ end offsets after the drill"
  if [[ "$DLQ_BEFORE" =~ ^[0-9]+$ && "$DLQ_AFTER" =~ ^[0-9]+$ ]]; then
    DLQ_DELTA=$((DLQ_AFTER - DLQ_BEFORE))
  fi
  info "DLQ end offsets after: $DLQ_AFTER (delta=$DLQ_DELTA)"

  evaluate_loadtest_gates
  local total_acked
  total_acked="$(jq -r '.total_acked // 0' <<<"$LOAD_JSON")"
  if ! wait_for_mongo_persisted "$total_acked"; then
    add_failure "Mongo persisted docs ($MONGO_COUNT) did not reach ACKed sends ($total_acked) within ${MONGO_TIMEOUT}s"
  fi

  if [[ "$target" == "gateway" ]]; then
    capture_metrics gateway after || true
    evaluate_gateway_metrics
  else
    capture_metrics msgworker after || true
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
  fi

  write_summary
  if (( PASS == 0 )); then
    fail "${target} fault drill failed; inspect $OUT_DIR/summary.md"
  fi
  info "${target} fault drill passed"
}

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  if (( LOAD_STARTED == 1 )) && [[ -n "$LOAD_PID" ]] && kill -0 "$LOAD_PID" 2>/dev/null; then
    info "Stopping load generator pid=$LOAD_PID"
    kill -TERM "$LOAD_PID" 2>/dev/null || true
    wait "$LOAD_PID" 2>/dev/null || true
  fi
  exit "$rc"
}
trap cleanup EXIT INT TERM

main() {
  parse_args "$@"
  ensure_tools
  ensure_gateway_reachable
  ensure_loadtest_binary

  if [[ "$RUN_ALL" == "1" ]]; then
    run_target gateway "$BASE_OUT_DIR/gateway"
    run_target msgworker "$BASE_OUT_DIR/msgworker"
  else
    run_target "$TARGET" "$BASE_OUT_DIR"
  fi
}

main "$@"
