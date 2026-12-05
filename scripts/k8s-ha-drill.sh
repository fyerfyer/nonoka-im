#!/usr/bin/env bash
#
# k8s-ha-drill.sh — HA behaviour drills for the Nonoka IM multi-node kind lab.
#
# Modes:
#   pdb        Eviction API: first gateway eviction allowed, second denied
#              while the PDB reports zero disruptions allowed.
#   drain      Drain a worker node under SDK load; gate PDB/eviction, gateway
#              reconnects, ACK >= 99%, Mongo >= ACKed and Kafka lag 0.
#   rollout    Roll gateway/msgworker/agent deployments under load; sample
#              unavailableReplicas every second and require 0.
#   hpa        Drive gateway/msgworker HPA scale-up with load (+ optional CPU
#              burners in the lab), then require one-at-a-time scale-down to
#              minReplicas.
#   ingress    Run load through Traefik and roll the controller; require
#              reconnects and ACK >= 99%.
#   netpol     Create netshoot clients in nonoka/default/monitoring/traefik and
#              verify allowed and denied paths plus healthy kubelet probes.
#   topology   Assert max pod skew <= 1 across app nodes.
#   agent      Delegate to scripts/k8s-fault.sh agent (D1 graceful + D2 SIGKILL).
#   all        All of the above, with a top-level aggregate summary.
#
# Each mode writes <OUT_DIR>/<mode>/summary.json, summary.md and raw evidence.
# A missing measurement is never converted into a pass.
#
# Environment:
#   CLUSTER_NAME / KUBE_CONTEXT / NAMESPACE / RELEASE   lab identity
#   BASE_URL / WS_URL                                   host endpoints
#   OUT_DIR                                             report root
#   USERS/RATE/DURATION/WARMUP/COOLDOWN/FAULT_DELAY     SDK load
#   HPA_USERS/HPA_RATE/HPA_DURATION/HPA_BURN_SECONDS    HPA load and burners
#   HPA_CPU_STRESS=0                                     disable CPU burners
#   DRAIN_NODE                                           explicit worker node
#   KAFKA_GROUP/KAFKA_BOOTSTRAP/MONGO_DB                data gates
#   METRICS_TOKEN                                        optional /metrics token
#
# Usage:
#   ./scripts/k8s-ha-drill.sh pdb
#   ./scripts/k8s-ha-drill.sh topology
#   ./scripts/k8s-ha-drill.sh all
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

CLUSTER_NAME="${CLUSTER_NAME:-nonoka-ha}"
KUBE_CONTEXT="${KUBE_CONTEXT:-kind-${CLUSTER_NAME}}"
NAMESPACE="${NAMESPACE:-nonoka}"
RELEASE="${RELEASE:-nonoka}"
BASE_URL="${BASE_URL:-http://127.0.0.1:18000}"
WS_URL="${WS_URL:-ws://127.0.0.1:18000/ws}"
BASE_OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/k8s-ha-drill-$(date +%Y%m%d-%H%M%S)}"

USERS="${USERS:-40}"
RATE="${RATE:-1}"
DURATION="${DURATION:-150s}"
WARMUP="${WARMUP:-5s}"
COOLDOWN="${COOLDOWN:-15s}"
FAULT_DELAY="${FAULT_DELAY:-20}"
SETUP_CONCURRENCY="${SETUP_CONCURRENCY:-8}"
READY_TIMEOUT="${READY_TIMEOUT:-300}"
LAG_TIMEOUT="${LAG_TIMEOUT:-240}"
MONGO_TIMEOUT="${MONGO_TIMEOUT:-120}"

HPA_USERS="${HPA_USERS:-100}"
HPA_RATE="${HPA_RATE:-2}"
HPA_DURATION="${HPA_DURATION:-130s}"
HPA_BURN_SECONDS="${HPA_BURN_SECONDS:-75}"
HPA_CPU_STRESS="${HPA_CPU_STRESS:-1}"
HPA_SCALE_TIMEOUT="${HPA_SCALE_TIMEOUT:-180}"
HPA_SCALE_DOWN_TIMEOUT="${HPA_SCALE_DOWN_TIMEOUT:-360}"
INGRESS_DELAY="${INGRESS_DELAY:-20}"
ROLLOUT_DELAY="${ROLLOUT_DELAY:-20}"
DRAIN_NODE="${DRAIN_NODE:-}"

KAFKA_GROUP="${KAFKA_GROUP:-msgworker-group}"
KAFKA_TOPIC="${KAFKA_TOPIC:-im-messages}"
KAFKA_DLQ_TOPIC="${KAFKA_DLQ_TOPIC:-im-messages-dlq}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
MONGO_DB="${MONGO_DB:-nonoka_im}"
METRICS_TOKEN="${METRICS_TOKEN:-}"

BIN="${BIN:-$ROOT/bin/loadtest}"
LOADTEST_BIN="$BIN"
SDK_TOKENS_FILE="${SDK_TOKENS_FILE:-$BASE_OUT_DIR/tokens-${USERS}.csv}"
TOKENS_FILE="$SDK_TOKENS_FILE"
export CLUSTER_NAME NAMESPACE RELEASE KUBE_CONTEXT BASE_URL WS_URL
export LOADTEST_BIN TOKENS_FILE

# shellcheck source=scripts/lib/k8s.sh
source "$ROOT/scripts/lib/k8s.sh"

MODE=""
OUT_DIR=""
PASS=1
LOAD_JSON="{}"
LOAD_REPORT=""
FAULT_READY_SECONDS=0

declare -A GW_SHUTDOWN_BEFORE=()
declare -A GW_SHUTDOWN_AFTER=()

NETPOL_CLIENT_REFS=()
NETPOL_CREATED_MONITORING=0
SAMPLER_PID=""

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
      pdb|drain|rollout|hpa|ingress|netpol|topology|agent|all)
        [[ -z "$MODE" ]] || fail "only one mode may be selected"
        MODE="$1"
        ;;
      -h|--help) usage; exit 0 ;;
      *) fail "unknown argument '$1'; use --help" ;;
    esac
    shift
  done
  [[ -n "$MODE" ]] || fail "mode is required: pdb, drain, rollout, hpa, ingress, netpol, topology, agent or all"
}

ensure_tools() {
  require_tools kubectl jq curl go awk
  k8s_require_context
  k8s_require_namespace
  local item
  for item in USERS FAULT_DELAY INGRESS_DELAY ROLLOUT_DELAY HPA_USERS HPA_SCALE_TIMEOUT HPA_SCALE_DOWN_TIMEOUT; do
    [[ "${!item}" =~ ^[0-9]+$ ]] || fail "$item must be an integer (got '${!item}')"
  done
}

ensure_loadtest() {
  info "building $BIN"
  ensure_loadtest_binary || fail "failed to build ./test/loadtest"
  gateway_reachable || fail "gateway is not reachable at ${BASE_URL%/}/healthz; run scripts/k8s-up.sh"
}

ensure_sdk_tokens() {
  setup_sdk_tokens "$USERS" "$TOKENS_FILE" "$BASE_OUT_DIR/token-setup.log" || \
    fail "token setup failed; is the gateway at $BASE_URL reachable?"
}

# ---------------------------------------------------------------------------
# metrics helpers
# ---------------------------------------------------------------------------

snapshot_gateway_metrics() {
  local phase="$1" dir="$OUT_DIR/metrics/gateway-$1" file pod value
  rm -rf "$dir"
  mkdir -p "$dir"
  if capture_component_metrics gateway "$dir"; then
    for file in "$dir"/*.prom; do
      [[ -f "$file" ]] || continue
      pod="$(basename "$file" .prom)"
      value="$(metric_sum "$file" nonoka_gateway_shutdown_timeout_total 2>/dev/null || true)"
      [[ -n "$value" ]] || continue
      if [[ "$phase" == "before" ]]; then
        GW_SHUTDOWN_BEFORE["$pod"]="$value"
      else
        GW_SHUTDOWN_AFTER["$pod"]="$value"
      fi
    done
    return 0
  fi
  return 1
}

evaluate_shutdown_timeout_gate() {
  local pod before after checked=0
  for pod in "${!GW_SHUTDOWN_BEFORE[@]}"; do
    before="${GW_SHUTDOWN_BEFORE[$pod]}"
    after="${GW_SHUTDOWN_AFTER[$pod]:-}"
    [[ -n "$after" ]] || continue
    checked=1
    if awk -v a="$after" -v b="$before" 'BEGIN { exit !(a > b) }'; then
      add_failure "gateway pod $pod shutdown_timeout_total increased ($before -> $after)"
    fi
  done
  summary_gate "shutdown_timeout not increased" "$( (( checked == 1 )) && echo pass || echo skip )" \
    "gateways_checked=$checked"
}

# ---------------------------------------------------------------------------
# load helpers
# ---------------------------------------------------------------------------

prepare_tokens_for() {
  local users="$1" file="$2" log="$3"
  TOKENS_FILE="$file"
  export TOKENS_FILE
  setup_sdk_tokens "$users" "$file" "$log" || fail "token setup failed for $users users"
}

run_load_and_wait() {
  local name="$1" users="$2" rate="$3" duration="$4" warmup="$5" cooldown="$6"
  start_sdk_load "$OUT_DIR/${name}.json" "$OUT_DIR/loadtest.log" \
    "$users" "$rate" "$warmup" "$duration" "$cooldown" || fail "load generator exited immediately"
}

finish_load() {
  if ! wait_sdk_load; then
    tail -n 60 "$OUT_DIR/loadtest.log" >&2 || true
    add_failure "load generator failed; see $OUT_DIR/loadtest.log"
    return 1
  fi
  return 0
}

wait_mongo_at_least_acked() {
  local target deadline count
  target="$(jq -r '.total_acked // 0' <<<"$LOAD_JSON")"
  [[ "$target" =~ ^[0-9]+$ ]] || { add_failure "loadtest total_acked is not an integer"; return 1; }
  deadline=$((SECONDS + MONGO_TIMEOUT))
  while :; do
    count="$(mongo_docs_since "$MONGO_DB" "$LOAD_START_ISO" 2>/dev/null || true)"
    if [[ "$count" =~ ^[0-9]+$ ]] && (( count >= target )); then
      summary_gate "Mongo docs >= ACKed sends" pass "mongo=$count acked=$target"
      return 0
    fi
    if (( SECONDS >= deadline )); then
      summary_gate "Mongo docs >= ACKed sends" fail "mongo=${count:-unknown} acked=$target"
      return 1
    fi
    sleep 2
  done
}

evaluate_load_gates() {
  local require_reconnects="${1:-0}"
  local total_sent total_acked ack_pct reconnects
  total_sent="$(jq -r '.total_sent // 0' <<<"$LOAD_JSON")"
  total_acked="$(jq -r '.total_acked // 0' <<<"$LOAD_JSON")"
  reconnects="$(jq -r '.reconnects // 0' <<<"$LOAD_JSON")"
  ack_pct="$(awk -v a="$total_acked" -v s="$total_sent" \
    'BEGIN { if (s <= 0) print 0; else printf "%.2f", a * 100 / s }')"
  summary_gate "load sent > 0" "$( (( total_sent > 0 )) && echo pass || echo fail )" \
    "sent=$total_sent acked=$total_acked"
  summary_gate "ACK ratio >= 99%" \
    "$(awk -v p="$ack_pct" 'BEGIN { print (p >= 99.0 ? "pass" : "fail") }')" \
    "sent=$total_sent acked=$total_acked pct=$ack_pct"
  if [[ "$require_reconnects" == "1" ]]; then
    summary_gate "SDK reconnects > 0" "$( (( reconnects > 0 )) && echo pass || echo fail )" \
      "reconnects=$reconnects"
  fi
}

wait_kafka_gate() {
  if wait_kafka_group_stable "$KAFKA_GROUP" "$LAG_TIMEOUT"; then
    summary_gate "Kafka Stable + lag 0" pass "state=$KAFKA_STATE_AFTER lag=$KAFKA_LAG_AFTER"
    return 0
  fi
  summary_gate "Kafka Stable + lag 0" fail "state=$KAFKA_STATE_AFTER lag=$KAFKA_LAG_AFTER"
  return 1
}

finish_mode() {
  local scenario="$1" extra="$2"
  [[ "$(summary_status)" == "pass" ]] || PASS=0
  summary_write "$OUT_DIR" "$scenario" "$extra"
  (( PASS == 1 ))
}

# ---------------------------------------------------------------------------
# PDB
# ---------------------------------------------------------------------------

pdb_name_for() {
  local component="$1"
  kcn get pdb -l "app.kubernetes.io/component=$component" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

pdb_disruptions_allowed() {
  local pdb="$1"
  kcn get pdb "$pdb" -o jsonpath='{.status.disruptionsAllowed}' 2>/dev/null
}

pdb_healthy_shortfall() {
  local pdb="$1" healthy desired
  healthy="$(kcn get pdb "$pdb" -o jsonpath='{.status.currentHealthy}' 2>/dev/null)"
  desired="$(kcn get pdb "$pdb" -o jsonpath='{.status.desiredHealthy}' 2>/dev/null)"
  [[ "$healthy" =~ ^[0-9]+$ && "$desired" =~ ^[0-9]+$ ]] || { echo 0; return; }
  if (( healthy < desired )); then echo 1; else echo 0; fi
}

run_pdb() {
  local pdb pods first second rc outdir="$OUT_DIR"
  mkdir -p "$outdir"
  pdb="$(pdb_name_for gateway)"
  [[ -n "$pdb" ]] || fail "no gateway PodDisruptionBudget found"
  kcn get pdb "$pdb" -o yaml >"$outdir/pdb-before.yaml"
  local allowed_before
  allowed_before="$(pdb_disruptions_allowed "$pdb")"
  mapfile -t pods < <(discover_pods gateway)
  (( ${#pods[@]} >= 2 )) || fail "PDB drill needs two Ready gateway pods (found ${#pods[@]})"
  first="${pods[0]}"
  second="${pods[1]}"
  info "PDB $pdb: first eviction $first, second eviction $second"
  local eviction_started=$SECONDS

  if evict_pod "$first" "$outdir/evict-first.txt"; then
    summary_gate "first eviction allowed" pass "pod=$first"
  else
    rc=$?
    summary_gate "first eviction allowed" fail "pod=$first rc=$rc"
  fi

  # Wait until the PDB reflects the first disruption. The eviction API's
  # admission decision is based on this status, so firing the second eviction
  # before the controller observes the first pod would not prove anything.
  local deadline=$((SECONDS + 60)) observed_zero=0
  while (( SECONDS < deadline )); do
    if [[ "$(pdb_disruptions_allowed "$pdb")" == "0" ]] || (( $(pdb_healthy_shortfall "$pdb") == 1 )); then
      observed_zero=1
      break
    fi
    sleep 0.2
  done
  kcn get pdb "$pdb" -o yaml >"$outdir/pdb-during.yaml"
  summary_gate "PDB observed zero disruptions allowed" "$( (( observed_zero == 1 )) && echo pass || echo fail )" \
    "disruptionsAllowed=$(pdb_disruptions_allowed "$pdb") healthyShortfall=$(pdb_healthy_shortfall "$pdb")"

  set +e
  evict_pod "$second" "$outdir/evict-second.txt"
  rc=$?
  set -e
  if (( rc == 2 )); then
    summary_gate "second eviction denied by PDB" pass "pod=$second http=429"
  elif (( rc == 0 )); then
    summary_gate "second eviction denied by PDB" fail "pod=$second eviction was accepted"
  else
    summary_gate "second eviction denied by PDB" fail "pod=$second rc=$rc (see evict-second.txt)"
  fi

  local selector desired
  selector="$(component_selector gateway)"
  desired="$(deployment_field gateway '{.spec.replicas}')"
  wait_ready_pods "$selector" "$desired" "$READY_TIMEOUT" || add_failure "gateway did not recover to $desired Ready pods"
  FAULT_READY_SECONDS=$((SECONDS - eviction_started))
  kcn get pdb "$pdb" -o yaml >"$outdir/pdb-after.yaml"
  local allowed_after
  allowed_after="$(pdb_disruptions_allowed "$pdb")"
  summary_gate "PDB recovered budget" "$( [[ "$allowed_after" =~ ^[0-9]+$ ]] && (( allowed_after >= 1 )) && echo pass || echo fail )" \
    "disruptionsAllowed=$allowed_after"

  local extra
  extra="$(jq -n \
    --arg pdb "$pdb" \
    --arg first "$first" --arg second "$second" \
    --arg allowed_before "$allowed_before" --arg allowed_after "$allowed_after" \
    --argjson ready_seconds "$FAULT_READY_SECONDS" \
    '{pdb:$pdb,first_pod:$first,second_pod:$second,
      disruptions_allowed_before:($allowed_before|tonumber? // -1),
      disruptions_allowed_after:($allowed_after|tonumber? // -1),
      evidence:["pdb-before.yaml","pdb-during.yaml","pdb-after.yaml","evict-first.txt","evict-second.txt"]}')"
  finish_mode "k8s-ha-drill-pdb" "$extra"
}

# ---------------------------------------------------------------------------
# drain
# ---------------------------------------------------------------------------

worker_nodes() {
  kc get nodes -l '!node-role.kubernetes.io/control-plane' -o json |
    jq -r '.items[].metadata.name' | sort
}

pick_drain_node() {
  if [[ -n "$DRAIN_NODE" ]]; then
    printf '%s' "$DRAIN_NODE"
    return 0
  fi
  local best="" best_count=0 node count
  while IFS= read -r node; do
    count="$(kcn get pods -o json --field-selector "spec.nodeName=$node" 2>/dev/null |
      jq '[.items[] | select(.metadata.labels["app.kubernetes.io/name"] == "nonoka-im")
        | select(.metadata.deletionTimestamp == null)] | length' 2>/dev/null || echo 0)"
    if [[ "$count" =~ ^[0-9]+$ ]] && (( count > best_count )); then
      best="$node"
      best_count="$count"
    fi
  done < <(worker_nodes)
  [[ -n "$best" ]] || return 1
  printf '%s' "$best"
}

run_drain() {
  local node selector desired drain_start drain_seconds
  mkdir -p "$OUT_DIR"
  node="$(pick_drain_node)" || fail "no worker node with app pods found"
  info "draining worker node $node under SDK load"
  kc get node "$node" -o yaml >"$OUT_DIR/node-before.yaml"

  ensure_loadtest
  prepare_tokens_for "$USERS" "$SDK_TOKENS_FILE" "$OUT_DIR/token-setup.log"
  run_load_and_wait sdk "$USERS" "$RATE" "$DURATION" "$WARMUP" "$COOLDOWN"
  sleep "$FAULT_DELAY"
  if ! kill -0 "$LOAD_PID" 2>/dev/null; then
    tail -n 40 "$OUT_DIR/loadtest.log" >&2 || true
    fail "load generator exited before the drain"
  fi
  GW_SHUTDOWN_BEFORE=()
  GW_SHUTDOWN_AFTER=()
  snapshot_gateway_metrics before || true

  drain_start=$SECONDS
  set +e
  drain_node "$node" 600s >"$OUT_DIR/drain.log" 2>&1
  local drain_rc=$?
  set -e
  drain_seconds=$((SECONDS - drain_start))
  summary_gate "worker drain succeeded" "$( (( drain_rc == 0 )) && echo pass || echo fail )" \
    "node=$node rc=$drain_rc duration=${drain_seconds}s"

  finish_load || true
  wait_kafka_gate || true
  evaluate_load_gates 1
  wait_mongo_at_least_acked || true
  snapshot_gateway_metrics after || true
  evaluate_shutdown_timeout_gate

  uncordon_node "$node"
  kc get node "$node" -o yaml >"$OUT_DIR/node-after.yaml"
  if wait_all_app_deployments "$READY_TIMEOUT"; then
    summary_gate "all app Deployments recovered after uncordon" pass "node=$node"
  else
    summary_gate "all app Deployments recovered after uncordon" fail "node=$node"
  fi
  local unschedulable
  unschedulable="$(kc get node "$node" -o jsonpath='{.spec.unschedulable}' 2>/dev/null || true)"
  summary_gate "node uncordoned" "$( [[ "$unschedulable" != "true" ]] && echo pass || echo fail )" \
    "unschedulable=${unschedulable:-false}"

  local extra
  extra="$(jq -n \
    --arg node "$node" \
    --argjson drain_seconds "$drain_seconds" \
    --argjson drain_rc "$drain_rc" \
    --argjson load "$(sdk_load_summary)" \
    --arg load_report "$LOAD_REPORT" \
    '{node:$node,drain_seconds:$drain_seconds,drain_rc:$drain_rc,loadtest:$load,
      evidence:{drain_log:"drain.log",node_before:"node-before.yaml",node_after:"node-after.yaml",load_report:$load_report}}')"
  finish_mode "k8s-ha-drill-drain" "$extra"
}

# ---------------------------------------------------------------------------
# rollout
# ---------------------------------------------------------------------------

ROLLOUT_FROZEN_HPAS=()

freeze_rollout_hpas() {
  local component hpa deployment current file
  for component in gateway msgworker; do
    hpa="$(hpa_name_for "$component")"
    [[ -n "$hpa" ]] || continue
    deployment="$(discover_deployment "$component")" || continue
    current="$(kcn get deployment "$deployment" -o jsonpath='{.spec.replicas}' 2>/dev/null)"
    [[ "$current" =~ ^[0-9]+$ ]] || continue
    file="$OUT_DIR/hpa-${component}-before.json"
    kcn get hpa "$hpa" -o json >"$file"
    kcn patch hpa "$hpa" --type merge \
      -p "{\"spec\":{\"minReplicas\":$current,\"maxReplicas\":$current}}" >/dev/null
    ROLLOUT_FROZEN_HPAS+=("$component")
    info "froze HPA $hpa at current replicas=$current for the rollout drill"
  done
}

restore_rollout_hpas() {
  local component hpa file
  for component in "${ROLLOUT_FROZEN_HPAS[@]:-}"; do
    [[ -n "$component" ]] || continue
    hpa="$(hpa_name_for "$component")"
    file="$OUT_DIR/hpa-${component}-before.json"
    [[ -n "$hpa" && -f "$file" ]] || continue
    kcn patch hpa "$hpa" --type merge \
      -p "$(jq -c '{spec:{minReplicas:.spec.minReplicas,maxReplicas:.spec.maxReplicas}}' "$file")" >/dev/null
    info "restored HPA $hpa after the rollout drill"
  done
  ROLLOUT_FROZEN_HPAS=()
}

deployment_names_for_rollout() {
  local component name
  for component in gateway msgworker agent-worker; do
    name="$(discover_deployment "$component" 2>/dev/null || true)"
    [[ -n "$name" ]] && printf '%s\n' "$name"
  done
}

sample_unavailable() {
  local stop_file="$1" names_file="$2" out="$3" name json desired available ready unavailable
  while [[ ! -f "$stop_file" ]]; do
    while IFS= read -r name; do
      [[ -n "$name" ]] || continue
      json="$(kcn get deployment "$name" -o json 2>/dev/null || true)"
      desired="$(jq -r '.spec.replicas // 0' <<<"$json" 2>/dev/null || echo 0)"
      available="$(jq -r '.status.availableReplicas // 0' <<<"$json" 2>/dev/null || echo 0)"
      ready="$(jq -r '.status.readyReplicas // 0' <<<"$json" 2>/dev/null || echo 0)"
      unavailable="$(jq -r '.status.unavailableReplicas // 0' <<<"$json" 2>/dev/null || echo 0)"
      # unavailableReplicas counts a maxSurge pod that is not Ready yet even
      # when every desired replica is still available. The capacity gate is
      # therefore available < desired, not unavailable > 0.
      printf '%s\t%s\t%s\t%s\t%s\t%s\n' \
        "$(date +%s)" "$name" "$desired" "$available" "$ready" "$unavailable" >>"$out"
    done <"$names_file"
    sleep 1
  done
}

run_rollout() {
  local names=() name
  mkdir -p "$OUT_DIR"
  mapfile -t names < <(deployment_names_for_rollout)
  (( ${#names[@]} >= 2 )) || fail "rollout drill needs gateway/msgworker Deployments"
  local names_file="$OUT_DIR/deployments.txt"
  printf '%s\n' "${names[@]}" >"$names_file"

  ensure_loadtest
  prepare_tokens_for "$USERS" "$SDK_TOKENS_FILE" "$OUT_DIR/token-setup.log"
  # A concurrent HPA scale-up adds unavailable pods that are not caused by the
  # rollout. Freeze the autoscalers at the current replica count so this drill
  # measures the Deployment strategy; the dedicated hpa mode tests scaling.
  ROLLOUT_FROZEN_HPAS=()
  freeze_rollout_hpas
  run_load_and_wait sdk "$USERS" "$RATE" "$DURATION" "$WARMUP" "$COOLDOWN"
  sleep "$ROLLOUT_DELAY"
  if ! kill -0 "$LOAD_PID" 2>/dev/null; then
    fail "load generator exited before the rollout"
  fi
  GW_SHUTDOWN_BEFORE=()
  GW_SHUTDOWN_AFTER=()
  snapshot_gateway_metrics before || true

  local stop_file="$OUT_DIR/.sampler-stop"
  rm -f "$stop_file"
  sample_unavailable "$stop_file" "$names_file" "$OUT_DIR/unavailable.tsv" &
  SAMPLER_PID=$!

  local rollout_rc=0
  for name in "${names[@]}"; do
    kcn rollout restart "deployment/$name" >/dev/null
  done
  for name in "${names[@]}"; do
    if ! kcn rollout status "deployment/$name" --timeout="${READY_TIMEOUT}s" >"$OUT_DIR/rollout-${name}.log" 2>&1; then
      rollout_rc=1
    fi
  done
  touch "$stop_file"
  wait "$SAMPLER_PID" 2>/dev/null || true
  SAMPLER_PID=""

  summary_gate "rollout completed" "$( (( rollout_rc == 0 )) && echo pass || echo fail )" "deployments=${names[*]}"
  local max_unavailable availability_breaches samples
  read -r max_unavailable availability_breaches samples < <(awk -F'\t' '
    { if ($6 > max) max = $6; if ($3 > 0 && $4 < $3) breaches++; n++ }
    END { printf "%d %d %d\n", max + 0, breaches + 0, n + 0 }
  ' "$OUT_DIR/unavailable.tsv")
  summary_gate "availableReplicas never below desired" \
    "$( (( availability_breaches == 0 )) && echo pass || echo fail )" \
    "breaches=$availability_breaches samples=$samples"
  summary_gate "extra unavailable within maxSurge" \
    "$( (( max_unavailable <= 1 )) && echo pass || echo fail )" \
    "max_unavailable=$max_unavailable"

  local bad_pods
  bad_pods="$(kcn get pods -l 'app.kubernetes.io/name=nonoka-im' -o json |
    jq '[.items[] | select(any(.status.containerStatuses[]?; .state.waiting.reason == "CrashLoopBackOff" or .state.waiting.reason == "ImagePullBackOff" or .state.terminated.reason == "Error"))] | length')"
  summary_gate "no failed app pods" "$( (( bad_pods == 0 )) && echo pass || echo fail )" "failed_pods=$bad_pods"

  finish_load || true
  restore_rollout_hpas
  wait_kafka_gate || true
  evaluate_load_gates 1
  wait_mongo_at_least_acked || true
  snapshot_gateway_metrics after || true
  evaluate_shutdown_timeout_gate

  local extra
  extra="$(jq -n \
    --argjson load "$(sdk_load_summary)" \
    --argjson max_unavailable "$max_unavailable" \
    --argjson availability_breaches "$availability_breaches" \
    --argjson samples "$samples" \
    --arg load_report "$LOAD_REPORT" \
    --arg deployments "${names[*]}" \
    '{deployments:($deployments|split(" ")),max_unavailable_replicas:$max_unavailable,
      availability_breaches:$availability_breaches,samples:$samples,
      loadtest:$load,evidence:{load_report:$load_report,unavailable_samples:"unavailable.tsv"}}')"
  finish_mode "k8s-ha-drill-rollout" "$extra"
}

# ---------------------------------------------------------------------------
# ingress
# ---------------------------------------------------------------------------

traefik_deployment() {
  kc -n traefik get deployment -l 'app.kubernetes.io/name=traefik' -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

run_ingress() {
  local traefik
  mkdir -p "$OUT_DIR"
  kcn get ingress -o yaml >"$OUT_DIR/ingress-before.yaml"
  traefik="$(traefik_deployment)"
  [[ -n "$traefik" ]] || fail "Traefik Deployment not found in namespace traefik"

  ensure_loadtest
  prepare_tokens_for "$USERS" "$SDK_TOKENS_FILE" "$OUT_DIR/token-setup.log"
  run_load_and_wait sdk "$USERS" "$RATE" "$DURATION" "$WARMUP" "$COOLDOWN"
  sleep "$INGRESS_DELAY"
  if ! kill -0 "$LOAD_PID" 2>/dev/null; then
    fail "load generator exited before the Traefik rollout"
  fi
  GW_SHUTDOWN_BEFORE=()
  GW_SHUTDOWN_AFTER=()
  snapshot_gateway_metrics before || true

  kc -n traefik rollout restart "deployment/$traefik" >/dev/null
  local rollout_rc=0
  if ! kc -n traefik rollout status "deployment/$traefik" --timeout="${READY_TIMEOUT}s" \
    >"$OUT_DIR/traefik-rollout.log" 2>&1; then
    rollout_rc=1
  fi
  summary_gate "Traefik rollout completed" "$( (( rollout_rc == 0 )) && echo pass || echo fail )" \
    "deployment=$traefik"

  finish_load || true
  wait_kafka_gate || true
  evaluate_load_gates 1
  wait_mongo_at_least_acked || true
  snapshot_gateway_metrics after || true
  evaluate_shutdown_timeout_gate

  local ready desired
  local selector
  selector="$(component_selector gateway)"
  desired="$(deployment_field gateway '{.spec.replicas}')"
  ready="$(ready_pod_count "$selector" || echo 0)"
  summary_gate "gateway Ready after Traefik rollout" "$( (( ready >= desired )) && echo pass || echo fail )" \
    "ready=$ready desired=$desired"

  local extra
  extra="$(jq -n \
    --argjson load "$(sdk_load_summary)" \
    --arg load_report "$LOAD_REPORT" \
    --arg traefik "$traefik" \
    '{traefik_deployment:$traefik,loadtest:$load,
      evidence:{load_report:$load_report,ingress:"ingress-before.yaml",rollout_log:"traefik-rollout.log"}}')"
  finish_mode "k8s-ha-drill-ingress" "$extra"
}

# ---------------------------------------------------------------------------
# NetworkPolicy
# ---------------------------------------------------------------------------

namespace_service() {
  local component="$1"
  kcn get service -l "app.kubernetes.io/component=$component" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

create_netpol_client() {
  local ns="$1" name="netpol-client"
  kc -n "$ns" apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${name}
  namespace: ${ns}
  labels:
    app: netpol-client
spec:
  restartPolicy: Never
  containers:
    - name: netshoot
      image: nicolaka/netshoot:latest
      imagePullPolicy: IfNotPresent
      command: ["sleep", "900"]
EOF
  kc -n "$ns" wait --for=condition=Ready "pod/${name}" --timeout=120s >/dev/null
  NETPOL_CLIENT_REFS+=("${ns}/${name}")
}

netpol_exec() {
  local ns="$1" target="$2" port="$3"
  kc -n "$ns" exec netpol-client -- nc -z -w 3 "$target" "$port" >/dev/null 2>&1
}

run_netpol() {
  local cni="" gw_svc mw_svc gw_fqdn mw_fqdn
  mkdir -p "$OUT_DIR"
  if kc get daemonset -n kube-system calico-node >/dev/null 2>&1; then
    cni="calico"
  elif kc get daemonset -n kube-system cilium >/dev/null 2>&1; then
    cni="cilium"
  fi
  if [[ -z "$cni" ]]; then
    fail "NetworkPolicy drill requires Calico or Cilium; this cluster does not enforce NetworkPolicy (kindnet)"
  fi
  summary_gate "CNI enforces NetworkPolicy" pass "cni=$cni"

  if ! kc get namespace monitoring >/dev/null 2>&1; then
    kc create namespace monitoring >/dev/null
    NETPOL_CREATED_MONITORING=1
  fi
  gw_svc="$(namespace_service gateway)"
  mw_svc="$(namespace_service msgworker)"
  [[ -n "$gw_svc" && -n "$mw_svc" ]] || fail "gateway/msgworker Services not found"
  gw_fqdn="${gw_svc}.${NAMESPACE}.svc.cluster.local"
  mw_fqdn="${mw_svc}.${NAMESPACE}.svc.cluster.local"

  info "creating netshoot clients in nonoka/default/monitoring/traefik"
  create_netpol_client "$NAMESPACE"
  create_netpol_client default
  create_netpol_client monitoring
  create_netpol_client traefik
  kc -n traefik get pods -o wide >"$OUT_DIR/netpol-clients.txt" || true

  local pass=0 fail_count=0
  if netpol_exec "$NAMESPACE" "$gw_fqdn" 8000; then
    summary_gate "nonoka -> gateway:8000 allowed" pass ""
    pass=$((pass + 1))
  else
    summary_gate "nonoka -> gateway:8000 allowed" fail ""
    fail_count=$((fail_count + 1))
  fi
  if netpol_exec "$NAMESPACE" "$mw_fqdn" 18001; then
    summary_gate "nonoka -> msgworker:18001 allowed" pass ""
    pass=$((pass + 1))
  else
    summary_gate "nonoka -> msgworker:18001 allowed" fail ""
    fail_count=$((fail_count + 1))
  fi
  if netpol_exec monitoring "$gw_fqdn" 8000; then
    summary_gate "monitoring -> gateway:8000 allowed" pass ""
    pass=$((pass + 1))
  else
    summary_gate "monitoring -> gateway:8000 allowed" fail ""
    fail_count=$((fail_count + 1))
  fi
  if netpol_exec monitoring "$mw_fqdn" 18001; then
    summary_gate "monitoring -> msgworker:18001 allowed" pass ""
    pass=$((pass + 1))
  else
    summary_gate "monitoring -> msgworker:18001 allowed" fail ""
    fail_count=$((fail_count + 1))
  fi
  if netpol_exec default "$gw_fqdn" 8000; then
    summary_gate "default -> gateway:8000 denied" fail "connection unexpectedly allowed"
    fail_count=$((fail_count + 1))
  else
    summary_gate "default -> gateway:8000 denied" pass ""
    pass=$((pass + 1))
  fi
  if netpol_exec default "$mw_fqdn" 18001; then
    summary_gate "default -> msgworker:18001 denied" fail "connection unexpectedly allowed"
    fail_count=$((fail_count + 1))
  else
    summary_gate "default -> msgworker:18001 denied" pass ""
    pass=$((pass + 1))
  fi
  if netpol_exec traefik "$gw_fqdn" 8000; then
    summary_gate "non-traefik pod in traefik ns -> gateway denied" fail "connection unexpectedly allowed"
    fail_count=$((fail_count + 1))
  else
    summary_gate "non-traefik pod in traefik ns -> gateway denied" pass ""
    pass=$((pass + 1))
  fi

  # Kubelet probes must keep working now that policies are enforced.
  local unhealthy=0 selector
  for selector in "$(component_selector gateway)" "$(component_selector msgworker)" \
    "$(component_selector agent-worker)" "$(component_selector bot-worker)"; do
    local pods ready_pods
    pods="$(kcn get pods -l "$selector" -o json 2>/dev/null |
      jq '[.items[] | select(.metadata.deletionTimestamp == null)] | length' || echo 0)"
    ready_pods="$(ready_pod_count "$selector" || echo 0)"
    (( pods > 0 && ready_pods != pods )) && unhealthy=$((unhealthy + pods - ready_pods))
  done
  summary_gate "kubelet probes healthy under policy" "$( (( unhealthy == 0 )) && echo pass || echo fail )" \
    "unhealthy_pods=$unhealthy"
  if curl -fsS --max-time 5 "${BASE_URL%/}/healthz" >/dev/null 2>&1; then
    summary_gate "Traefik -> gateway public path works" pass ""
  else
    summary_gate "Traefik -> gateway public path works" fail ""
  fi

  cleanup_netpol
  local extra
  extra="$(jq -n --arg cni "$cni" --arg gw "$gw_fqdn" --arg mw "$mw_fqdn" \
    --argjson allowed "$pass" --argjson denied_or_failed "$fail_count" \
    '{cni:$cni,gateway_service:$gw,msgworker_service:$mw,
      allowed_checks:$allowed,denied_checks:$denied_or_failed,
      evidence:["netpol-clients.txt"]}')"
  finish_mode "k8s-ha-drill-netpol" "$extra"
}

cleanup_netpol() {
  local ref ns pod
  for ref in "${NETPOL_CLIENT_REFS[@]:-}"; do
    [[ -n "$ref" ]] || continue
    ns="${ref%%/*}"
    pod="${ref#*/}"
    kc -n "$ns" delete pod "$pod" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  done
  NETPOL_CLIENT_REFS=()
  if (( NETPOL_CREATED_MONITORING == 1 )); then
    kc delete namespace monitoring --ignore-not-found --wait=false >/dev/null 2>&1 || true
    NETPOL_CREATED_MONITORING=0
  fi
}

# ---------------------------------------------------------------------------
# topology
# ---------------------------------------------------------------------------

run_topology() {
  local -a nodes=()
  mkdir -p "$OUT_DIR"
  mapfile -t nodes < <(app_nodes)
  (( ${#nodes[@]} >= 2 )) || fail "topology drill needs at least two app nodes"
  kcn get deployment -o json >"$OUT_DIR/deployments.json"
  local -a components=(gateway msgworker agent-worker bot-worker)
  local component max_skew=0
  for component in "${components[@]}"; do
    local selector total pending
    selector="$(component_selector "$component")"
    total="$(kcn get pods -l "$selector" -o json 2>/dev/null |
      jq '[.items[] | select(.metadata.deletionTimestamp == null) | select(.status.phase == "Running")] | length' || echo 0)"
    pending="$(kcn get pods -l "$selector" -o json 2>/dev/null |
      jq '[.items[] | select(.metadata.deletionTimestamp == null) | select(.status.phase == "Pending")] | length' || echo 0)"
    if (( total == 0 )); then
      summary_gate "$component topology spread" skip "component disabled or no pods"
      continue
    fi
    summary_gate "$component has no Pending pods" "$( (( pending == 0 )) && echo pass || echo fail )" \
      "pending=$pending"
    local -A counts=()
    local node
    for node in "${nodes[@]}"; do counts["$node"]=0; done
    while IFS= read -r node; do
      [[ -n "$node" && -n "${counts[$node]:-}" ]] && counts["$node"]=$((counts["$node"] + 1))
    done < <(kcn get pods -l "$selector" -o json 2>/dev/null |
      jq -r '.items[] | select(.metadata.deletionTimestamp == null)
        | select(.status.phase == "Running") | .spec.nodeName')
    local min=999999 max=0 count
    local row="$component"
    for node in "${nodes[@]}"; do
      count="${counts[$node]:-0}"
      (( count < min )) && min=$count
      (( count > max )) && max=$count
      row+=" $node=$count"
    done
    local skew=$((max - min))
    (( skew > max_skew )) && max_skew=$skew
    summary_gate "$component max skew <= 1" "$( (( skew <= 1 )) && echo pass || echo fail )" \
      "skew=$skew $row"

    local constraints
    constraints="$(kcn get deployment "$(discover_deployment "$component")" -o json |
      jq '.spec.template.spec.topologySpreadConstraints | length')"
    summary_gate "$component has topologySpreadConstraints" "$( (( constraints > 0 )) && echo pass || echo fail )" \
      "constraints=$constraints"
  done

  local extra
  extra="$(jq -n --arg nodes "${nodes[*]}" --argjson max_skew "$max_skew" \
    '{app_nodes:($nodes|split(" ")),max_skew:$max_skew,evidence:["deployments.json"]}')"
  finish_mode "k8s-ha-drill-topology" "$extra"
}

# ---------------------------------------------------------------------------
# HPA
# ---------------------------------------------------------------------------

hpa_name_for() {
  local component="$1"
  kcn get hpa -l "app.kubernetes.io/component=$component" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

replicas_for_component() {
  local component="$1" deployment
  deployment="$(discover_deployment "$component")" || { echo 0; return; }
  kcn get deployment "$deployment" -o jsonpath='{.spec.replicas}' 2>/dev/null
}

start_cpu_burner() {
  local component="$1" seconds="$2" pod
  pod="$(discover_pods "$component" | head -n 1)"
  [[ -n "$pod" ]] || return 1
  info "starting ${seconds}s CPU burner in $component pod $pod"
  kcn exec "$pod" -- timeout "$seconds" sh -c 'while :; do :; done' >/dev/null 2>&1 &
  CPU_BURNER_PIDS+=("$!")
}

CPU_BURNER_PIDS=()

wait_for_hpa_min() {
  local hpa_gw="$1" hpa_mw="$2" min_gw="$3" min_mw="$4"
  local deadline=$((SECONDS + HPA_SCALE_DOWN_TIMEOUT)) gw mw
  while (( SECONDS < deadline )); do
    gw="$(replicas_for_component gateway)"
    mw="$(replicas_for_component msgworker)"
    if [[ "$gw" == "$min_gw" && "$mw" == "$min_mw" ]]; then
      return 0
    fi
    sleep 5
  done
  return 1
}

run_hpa() {
  local hpa_gw hpa_mw min_gw min_mw max_gw max_mw
  mkdir -p "$OUT_DIR"
  hpa_gw="$(hpa_name_for gateway)"
  hpa_mw="$(hpa_name_for msgworker)"
  [[ -n "$hpa_gw" && -n "$hpa_mw" ]] || fail "gateway/msgworker HPAs not found"
  if ! kc top nodes >/dev/null 2>&1; then
    fail "metrics-server is not available; HPA cannot work"
  fi
  min_gw="$(kcn get hpa "$hpa_gw" -o jsonpath='{.spec.minReplicas}')"
  max_gw="$(kcn get hpa "$hpa_gw" -o jsonpath='{.spec.maxReplicas}')"
  min_mw="$(kcn get hpa "$hpa_mw" -o jsonpath='{.spec.minReplicas}')"
  max_mw="$(kcn get hpa "$hpa_mw" -o jsonpath='{.spec.maxReplicas}')"
  info "HPA gateway $min_gw..$max_gw msgworker $min_mw..$max_mw"
  info "waiting for HPA to return to minReplicas before measuring scale-up"
  if ! wait_for_hpa_min "$hpa_gw" "$hpa_mw" "$min_gw" "$min_mw"; then
    fail "gateway/msgworker HPA did not return to minReplicas (gateway=$min_gw msgworker=$min_mw)"
  fi
  local start_gw start_mw
  start_gw="$(replicas_for_component gateway)"
  start_mw="$(replicas_for_component msgworker)"
  info "HPA start replicas: gateway=$start_gw msgworker=$start_mw"

  ensure_loadtest
  local hpa_tokens="$BASE_OUT_DIR/tokens-hpa-${HPA_USERS}.csv"
  prepare_tokens_for "$HPA_USERS" "$hpa_tokens" "$OUT_DIR/token-setup.log"
  run_load_and_wait sdk-hpa "$HPA_USERS" "$HPA_RATE" "$HPA_DURATION" "$WARMUP" "$COOLDOWN"
  sleep 20
  local stress_used=0
  if (( HPA_CPU_STRESS == 1 )); then
    stress_used=1
    start_cpu_burner gateway "$HPA_BURN_SECONDS" || true
    start_cpu_burner msgworker "$HPA_BURN_SECONDS" || true
  fi

  local deadline=$((SECONDS + HPA_SCALE_TIMEOUT)) peak_gw="$start_gw" peak_mw="$start_mw"
  while (( SECONDS < deadline )); do
    local gw mw
    gw="$(replicas_for_component gateway)"
    mw="$(replicas_for_component msgworker)"
    (( gw > peak_gw )) && peak_gw=$gw
    (( mw > peak_mw )) && peak_mw=$mw
    if (( peak_gw > min_gw && peak_mw > min_mw )); then
      break
    fi
    sleep 5
  done
  summary_gate "gateway HPA scaled above min" "$( (( peak_gw > min_gw )) && echo pass || echo fail )" \
    "min=$min_gw peak=$peak_gw start=$start_gw"
  summary_gate "msgworker HPA scaled above min" "$( (( peak_mw > min_mw )) && echo pass || echo fail )" \
    "min=$min_mw peak=$peak_mw start=$start_mw"

  finish_load || true
  local load_extra
  load_extra="$(sdk_load_summary)"
  local total_acked ack_pct
  total_acked="$(jq -r '.total_acked // 0' <<<"$LOAD_JSON")"
  ack_pct="$(jq -r '.ack_ratio_pct // 0' <<<"$load_extra")"
  summary_gate "HPA load ACK ratio >= 99%" \
    "$(awk -v p="$ack_pct" 'BEGIN { print (p >= 99.0 ? "pass" : "fail") }')" \
    "acked=$total_acked pct=$ack_pct"

  # Wait for CPU burners to exit before judging scale-down.
  local pid
  for pid in "${CPU_BURNER_PIDS[@]:-}"; do
    [[ -n "$pid" ]] && wait "$pid" 2>/dev/null || true
  done
  CPU_BURNER_PIDS=()

  local scale_file="$OUT_DIR/scale-down.tsv"
  : >"$scale_file"
  local down_deadline=$((SECONDS + HPA_SCALE_DOWN_TIMEOUT))
  local down_step_ok=1 below_min=0 last_gw last_mw
  last_gw="$(replicas_for_component gateway)"
  last_mw="$(replicas_for_component msgworker)"
  printf '%s\tgateway\t%s\n' "$(date +%s)" "$last_gw" >>"$scale_file"
  printf '%s\tmsgworker\t%s\n' "$(date +%s)" "$last_mw" >>"$scale_file"
  while (( SECONDS < down_deadline )); do
    local gw mw
    gw="$(replicas_for_component gateway)"
    mw="$(replicas_for_component msgworker)"
    if [[ "$gw" =~ ^[0-9]+$ && "$mw" =~ ^[0-9]+$ ]]; then
      (( gw < min_gw || mw < min_mw )) && below_min=1
      if (( last_gw - gw > 1 )); then
        down_step_ok=0
        add_failure "gateway HPA scaled down by more than one pod at a time ($last_gw -> $gw)"
      fi
      if (( last_mw - mw > 1 )); then
        down_step_ok=0
        add_failure "msgworker HPA scaled down by more than one pod at a time ($last_mw -> $mw)"
      fi
      if (( gw != last_gw )) || (( mw != last_mw )); then
        printf '%s\tgateway\t%s\n' "$(date +%s)" "$gw" >>"$scale_file"
        printf '%s\tmsgworker\t%s\n' "$(date +%s)" "$mw" >>"$scale_file"
        last_gw="$gw"
        last_mw="$mw"
      fi
      if (( gw == min_gw && mw == min_mw )); then
        break
      fi
    fi
    sleep 5
  done
  summary_gate "HPA scale-down one pod at a time" "$( (( down_step_ok == 1 )) && echo pass || echo fail )" \
    "samples=$scale_file"
  summary_gate "HPA never below minReplicas" "$( (( below_min == 0 )) && echo pass || echo fail )" \
    "gateway_min=$min_gw msgworker_min=$min_mw"
  summary_gate "HPA returned to minReplicas" \
    "$( (( last_gw == min_gw && last_mw == min_mw )) && echo pass || echo fail )" \
    "gateway=$last_gw/$min_gw msgworker=$last_mw/$min_mw"

  kcn get hpa "$hpa_gw" -o yaml >"$OUT_DIR/hpa-gateway-after.yaml"
  kcn get hpa "$hpa_mw" -o yaml >"$OUT_DIR/hpa-msgworker-after.yaml"
  local extra
  extra="$(jq -n \
    --argjson load "$load_extra" \
    --argjson stress_used "$(json_bool "$stress_used")" \
    --argjson peak_gateway "$peak_gw" --argjson peak_msgworker "$peak_mw" \
    --argjson min_gateway "$min_gw" --argjson min_msgworker "$min_mw" \
    --argjson final_gateway "$last_gw" --argjson final_msgworker "$last_mw" \
    --arg load_report "$LOAD_REPORT" \
    '{loadtest:$load,cpu_stress_used:$stress_used,
      gateway:{min:$min_gateway,peak:$peak_gateway,final:$final_gateway},
      msgworker:{min:$min_msgworker,peak:$peak_msgworker,final:$final_msgworker},
      evidence:{load_report:$load_report,scale_samples:"scale-down.tsv"}}')"
  finish_mode "k8s-ha-drill-hpa" "$extra"
}

# ---------------------------------------------------------------------------
# agent
# ---------------------------------------------------------------------------

run_agent() {
  local rc=0
  mkdir -p "$OUT_DIR"
  info "delegating agent D1/D2 drills to scripts/k8s-fault.sh"
  OUT_DIR="$OUT_DIR/fault" "$ROOT/scripts/k8s-fault.sh" agent >"$OUT_DIR/agent-fault.log" 2>&1 || rc=$?
  summary_gate "agent D1/D2 fault drills" "$( (( rc == 0 )) && echo pass || echo fail )" \
    "exit=$rc log=$OUT_DIR/agent-fault.log"
  local extra
  extra="$(jq -n --argjson rc "$rc" \
    '{exit_code:$rc,evidence:{log:"agent-fault.log",d1:"fault/agent-d1/summary.json",d2:"fault/agent-d2/summary.json"}}')"
  finish_mode "k8s-ha-drill-agent" "$extra"
}

# ---------------------------------------------------------------------------
# all
# ---------------------------------------------------------------------------

run_all() {
  local mode rc all_ok=1
  local -a modes=(pdb topology rollout ingress netpol hpa drain agent)
  local -A results=()
  for mode in "${modes[@]}"; do
    info "################ ${mode} ################"
    OUT_DIR="$BASE_OUT_DIR/$mode"
    PASS=1
    summary_reset
    set +e
    "run_${mode}"
    rc=$?
    set -e
    results["$mode"]="$rc"
    (( rc == 0 )) || all_ok=0
  done
  OUT_DIR="$BASE_OUT_DIR"
  PASS=1
  summary_reset
  for mode in "${modes[@]}"; do
    rc="${results[$mode]}"
    summary_gate "mode $mode" "$( (( rc == 0 )) && echo pass || echo fail )" "summary=$BASE_OUT_DIR/$mode/summary.json"
  done
  local extra
  extra="$(jq -n --arg root "$BASE_OUT_DIR" '{reports:{root:$root}}')"
  [[ "$(summary_status)" == "pass" ]] || PASS=0
  summary_write "$OUT_DIR" "k8s-ha-drill-all" "$extra"
  (( all_ok == 1 )) || return 1
}

# ---------------------------------------------------------------------------
# cleanup / entrypoint
# ---------------------------------------------------------------------------

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  restore_rollout_hpas || true
  stop_load
  cleanup_netpol
  if [[ -n "$SAMPLER_PID" ]] && kill -0 "$SAMPLER_PID" 2>/dev/null; then
    kill "$SAMPLER_PID" 2>/dev/null || true
    wait "$SAMPLER_PID" 2>/dev/null || true
  fi
  exit "$rc"
}
trap cleanup EXIT INT TERM

main() {
  parse_args "$@"
  ensure_tools
  mkdir -p "$BASE_OUT_DIR"

  if [[ "$MODE" == "all" ]]; then
    if ! run_all; then
      fail "HA drill failed; inspect $BASE_OUT_DIR/summary.md"
    fi
    info "all HA drills passed"
    return 0
  fi

  OUT_DIR="$BASE_OUT_DIR/$MODE"
  PASS=1
  summary_reset
  if ! "run_${MODE}"; then
    fail "$MODE drill failed; inspect $OUT_DIR/summary.md"
  fi
  info "$MODE drill passed"
}

main "$@"
