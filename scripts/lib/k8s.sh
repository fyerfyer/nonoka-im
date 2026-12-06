# shellcheck shell=bash
#
# scripts/lib/k8s.sh — shared helpers for the Nonoka IM kind Kubernetes labs.
#
# All helpers pin the kubectl context and only operate on the lab namespace.
# Source this file from a script that already sets:
#
#   set -euo pipefail
#   ROOT=...
#   source "$ROOT/scripts/lib/k8s.sh"
#
# Environment (all optional, read at call time):
#   CLUSTER_NAME        kind cluster name              (nonoka-ha)
#   KUBE_CONTEXT        kubectl context override       (kind-$CLUSTER_NAME)
#   NAMESPACE           lab namespace                  (nonoka)
#   RELEASE             Helm release name              (nonoka)
#   KAFKA_BOOTSTRAP     broker address inside Kafka     (localhost:9092)
#   KAFKA_POD           explicit Kafka pod override
#   MONGO_POD           explicit MongoDB pod override
#   POSTGRES_POD        explicit PostgreSQL pod override
#   METRICS_TOKEN       optional bearer token for /metrics

if [[ "${K8S_LIB_LOADED:-0}" == "1" ]]; then
  return 0
fi
K8S_LIB_LOADED=1

K8S_LIB_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
K8S_LIB_ROOT="$(cd -- "$K8S_LIB_DIR/../.." && pwd)"

# ---------------------------------------------------------------------------
# logging / small utilities
# ---------------------------------------------------------------------------

k8s_info() { echo "==> $*" >&2; }
k8s_warn() { echo "WARN: $*" >&2; }
k8s_fail() { echo "ERROR: $*" >&2; exit 1; }

# json_bool converts a 0/1 flag to a JSON boolean.
json_bool() {
  if [[ "${1:-0}" == "1" ]]; then
    echo true
  else
    echo false
  fi
}

# num_or_zero returns the argument when it looks like an integer, else 0.
num_or_zero() {
  if [[ "${1:-}" =~ ^-?[0-9]+$ ]]; then
    printf '%s' "$1"
  else
    printf '0'
  fi
}

# parse_duration_seconds converts Go-style 30s / 5m / 1h values to seconds.
# Plain integers are accepted as seconds.
parse_duration_seconds() {
  local value="${1:-0}"
  if [[ "$value" =~ ^([0-9]+)([smh]?)$ ]]; then
    local number="${BASH_REMATCH[1]}" unit="${BASH_REMATCH[2]}"
    case "$unit" in
      s|"") printf '%s' "$number" ;;
      m) printf '%s' "$((number * 60))" ;;
      h) printf '%s' "$((number * 3600))" ;;
    esac
    return 0
  fi
  return 1
}

# ---------------------------------------------------------------------------
# context / tools
# ---------------------------------------------------------------------------

kube_context() {
  printf '%s' "${KUBE_CONTEXT:-kind-${CLUSTER_NAME:-nonoka-ha}}"
}

k8s_namespace() {
  printf '%s' "${NAMESPACE:-nonoka}"
}

k8s_release() {
  printf '%s' "${RELEASE:-nonoka}"
}

kc() {
  kubectl --context "$(kube_context)" "$@"
}

kcn() {
  kc -n "$(k8s_namespace)" "$@"
}

require_tools() {
  local tool
  for tool in "$@"; do
    command -v "$tool" >/dev/null 2>&1 || k8s_fail "$tool is required in PATH"
  done
}

k8s_require_context() {
  local ctx
  ctx="$(kube_context)"
  kubectl config get-contexts "$ctx" >/dev/null 2>&1 || \
    k8s_fail "kubectl context '$ctx' does not exist; run scripts/k8s-up.sh first"
  case "$ctx" in
    kind-*) ;;
    *) k8s_fail "refusing to use non-kind kubectl context '$ctx'" ;;
  esac
}

k8s_require_namespace() {
  kcn get namespace "$(k8s_namespace)" >/dev/null 2>&1 || \
    k8s_fail "namespace '$(k8s_namespace)' not found; run scripts/k8s-up.sh first"
}

# ---------------------------------------------------------------------------
# wait helpers
# ---------------------------------------------------------------------------

wait_nodes_ready() {
  local timeout="${1:-300s}"
  kc wait --for=condition=Ready node --all --timeout="$timeout" >/dev/null
}

wait_deploy_available() {
  local deployment="$1" timeout="${2:-300s}"
  kcn rollout status "deployment/$deployment" --timeout="$timeout"
}

wait_job_complete() {
  local job="$1" timeout="${2:-300s}"
  kcn wait --for=condition=complete "job/$job" --timeout="$timeout" >/dev/null
}

# wait_ready_pods waits until at least $desired non-terminating Running pods
# selected by $selector report Ready.
wait_ready_pods() {
  local selector="$1" desired="$2" timeout_seconds="${3:-300}"
  local deadline
  deadline=$((SECONDS + timeout_seconds))
  local ready
  while :; do
    ready="$(ready_pod_count "$selector" 2>/dev/null || echo 0)"
    if [[ "$ready" =~ ^[0-9]+$ ]] && (( ready >= desired )); then
      return 0
    fi
    if (( SECONDS >= deadline )); then
      kcn get pods -o wide >&2 || true
      return 1
    fi
    sleep 2
  done
}

# wait_all_app_deployments waits until every Deployment labelled
# app.kubernetes.io/name=nonoka-im has availableReplicas >= spec.replicas.
wait_all_app_deployments() {
  local timeout_seconds="${1:-300}" names name
  local deadline
  deadline=$((SECONDS + timeout_seconds))
  while :; do
    names="$(kcn get deployment -l 'app.kubernetes.io/name=nonoka-im' \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null || true)"
    if [[ -n "$names" ]]; then
      local all_ready=1 desired available
      while IFS= read -r name; do
        [[ -n "$name" ]] || continue
        desired="$(kcn get deployment "$name" -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 0)"
        available="$(kcn get deployment "$name" -o jsonpath='{.status.availableReplicas}' 2>/dev/null || echo 0)"
        if [[ "$(num_or_zero "$available")" -lt "$(num_or_zero "$desired")" ]]; then
          all_ready=0
          break
        fi
      done <<<"$names"
      (( all_ready == 1 )) && return 0
    fi
    if (( SECONDS >= deadline )); then
      return 1
    fi
    sleep 2
  done
}

# ---------------------------------------------------------------------------
# discovery
# ---------------------------------------------------------------------------

component_selector() {
  local component="$1"
  printf 'app.kubernetes.io/name=nonoka-im,app.kubernetes.io/component=%s' "$component"
}

discover_deployment() {
  local component="$1" selector name
  selector="$(component_selector "$component")"

  name="$(kcn get deployment -l "$selector" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  if [[ -z "$name" ]]; then
    selector="app.kubernetes.io/instance=$(k8s_release),app.kubernetes.io/component=$component"
    name="$(kcn get deployment -l "$selector" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  fi
  if [[ -z "$name" ]]; then
    name="$(kcn get deployment -o json 2>/dev/null |
      jq -r --arg c "$component" '.items[] | select(.metadata.name | test($c)) | .metadata.name' |
      head -n 1 || true)"
  fi
  [[ -n "$name" ]] || return 1
  printf '%s' "$name"
}

discover_pods() {
  local component="$1" selector
  selector="$(component_selector "$component")"
  kcn get pods -l "$selector" --field-selector=status.phase=Running -o json 2>/dev/null |
    jq -r '.items[]
      | select(.metadata.deletionTimestamp == null)
      | select(.status.phase == "Running")
      | .metadata.name'
}

# discover_pods_including_terminating returns Running pods even if they have a
# deletion timestamp; used for pre-fault metric snapshots.
discover_pods_including_terminating() {
  local component="$1" selector
  selector="$(component_selector "$component")"
  kcn get pods -l "$selector" --field-selector=status.phase=Running -o json 2>/dev/null |
    jq -r '.items[] | select(.status.phase == "Running") | .metadata.name'
}

ready_pod_count() {
  local selector="$1"
  kcn get pods -l "$selector" -o json 2>/dev/null |
    jq '[.items[]
      | select(.metadata.deletionTimestamp == null)
      | select(.status.phase == "Running")
      | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))]
      | length'
}

pod_ready() {
  local pod="$1"
  [[ "$(kcn get pod "$pod" -o jsonpath='{range .status.conditions[*]}{.type}={.status}{"\n"}{end}' 2>/dev/null |
    awk -F= '$1=="Ready" {print $2}')" == "True" ]]
}

pod_node() {
  local pod="$1"
  kcn get pod "$pod" -o jsonpath='{.spec.nodeName}'
}

# deployment_field returns a jsonpath field from the component Deployment.
deployment_field() {
  local component="$1" field="$2" deployment
  deployment="$(discover_deployment "$component")" || return 1
  kcn get deployment "$deployment" -o jsonpath="$field"
}

# ---------------------------------------------------------------------------
# fault primitives
# ---------------------------------------------------------------------------

# evict_pod uses the policy/v1 Eviction API (not DELETE), so PodDisruptionBudget
# is enforced. Returns:
#   0  eviction accepted
#   2  eviction denied by a PodDisruptionBudget (HTTP 429)
#   1  any other error
evict_pod() {
  local pod="$1" out="${2:-/dev/null}"
  local ns payload rc
  ns="$(k8s_namespace)"
  payload="$(jq -nc --arg n "$pod" --arg ns "$ns" \
    '{apiVersion:"policy/v1",kind:"Eviction",metadata:{name:$n,namespace:$ns}}')"

  set +e
  printf '%s' "$payload" |
    kc create -f - --raw "/api/v1/namespaces/${ns}/pods/${pod}/eviction" >"$out" 2>&1
  rc=$?
  set -e
  if (( rc == 0 )); then
    return 0
  fi
  if grep -qiE '429|too many requests|cannot evict|disruption budget|disruptionBudget' "$out"; then
    return 2
  fi
  return 1
}

delete_pod_graceful() {
  local pod="$1" wait="${2:-false}"
  if [[ "$wait" == "true" ]]; then
    kcn delete pod "$pod" --wait=true >/dev/null
  else
    kcn delete pod "$pod" --wait=false >/dev/null
  fi
}

delete_pod_force() {
  local pod="$1"
  kcn delete pod "$pod" --grace-period=0 --force --wait=false >/dev/null
}

drain_node() {
  local node="$1" timeout="${2:-300s}"
  kcn drain "$node" --ignore-daemonsets --delete-emptydir-data --timeout="$timeout"
}

uncordon_node() {
  local node="$1"
  kcn uncordon "$node" >/dev/null
}

# app_nodes returns nodes labelled nonoka.io/app=true sorted by name.
app_nodes() {
  kc get nodes -l 'nonoka.io/app=true' -o json |
    jq -r '.items[].metadata.name' | sort
}

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------

component_metrics_port() {
  case "$1" in
    gateway) printf '8000' ;;
    msgworker) printf '18001' ;;
    agent|agent-worker) printf '8091' ;;
    bot|bot-worker) printf '8093' ;;
    *) return 1 ;;
  esac
}

# metric_sum sums all samples with the exact metric name. When label_re is
# given it is used as an ERE against the label block (e.g. 'class="foo"').
# Returns 1 when no matching sample exists, so callers never mistake a missing
# metric for a zero counter.
metric_sum() {
  local file="$1" metric="$2" label_re="${3:-}"
  [[ -f "$file" ]] || return 1
  awk -v m="$metric" -v re="$label_re" '
    BEGIN { found = 0; sum = 0 }
    $1 ~ /^#/ { next }
    {
      sample = $1
      name = sample
      labels = ""
      if (index(sample, "{") > 0) {
        name = substr(sample, 1, index(sample, "{") - 1)
        labels = substr(sample, index(sample, "{") + 1)
        sub(/}$/, "", labels)
      }
      if (name != m) next
      if (re != "" && labels !~ re) next
      found = 1
      sum += $2 + 0
    }
    END { if (!found) exit 1; printf "%.0f\n", sum }
  ' "$file"
}

# capture_component_metrics execs into each Running pod and writes
# <outdir>/<pod>.prom. Returns 0 when at least one pod produced metrics.
capture_component_metrics() {
  local component="$1" outdir="$2" port pod captured=0
  port="$(component_metrics_port "$component")" || {
    k8s_warn "unknown metrics component '$component'"
    return 1
  }
  mkdir -p "$outdir"
  while IFS= read -r pod; do
    [[ -n "$pod" ]] || continue
    local -a args=(exec "$pod" -- wget -qO- "http://127.0.0.1:${port}/metrics")
    if [[ -n "${METRICS_TOKEN:-}" ]]; then
      args=(exec "$pod" -- wget -qO- --header="Authorization: Bearer ${METRICS_TOKEN}" \
        "http://127.0.0.1:${port}/metrics")
    fi
    if kcn "${args[@]}" >"$outdir/${pod}.prom" 2>/dev/null && [[ -s "$outdir/${pod}.prom" ]]; then
      captured=1
    else
      k8s_warn "could not capture /metrics from $component pod $pod"
      rm -f "$outdir/${pod}.prom"
    fi
  done < <(discover_pods_including_terminating "$component" 2>/dev/null || true)
  (( captured == 1 ))
}

# component_metric_total reads one metric from every captured pod and prints
# "<pod> <value>" lines. Missing metrics are skipped with a warning.
component_metric_totals() {
  local component="$1" outdir="$2" metric="$3" label_re="${4:-}" file pod value
  for file in "$outdir"/*.prom; do
    [[ -f "$file" ]] || continue
    pod="$(basename "$file" .prom)"
    if value="$(metric_sum "$file" "$metric" "$label_re" 2>/dev/null)"; then
      printf '%s %s\n' "$pod" "$value"
    fi
  done
  return 0
}

# ---------------------------------------------------------------------------
# Kafka
# ---------------------------------------------------------------------------

kafka_bootstrap() {
  printf '%s' "${KAFKA_BOOTSTRAP:-localhost:9092}"
}

discover_kafka_pod() {
  if [[ -n "${KAFKA_POD:-}" ]]; then
    printf '%s' "$KAFKA_POD"
    return 0
  fi
  kcn get pods -l 'app.kubernetes.io/name=kafka' --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

kafka_exec() {
  local pod
  pod="$(discover_kafka_pod || true)"
  [[ -n "$pod" ]] || k8s_fail "no Kafka pod discovered; set KAFKA_POD"
  KAFKA_POD="$pod"
  kcn exec "$pod" -- "$@"
}

kafka_group_describe() {
  local group="$1"
  kafka_exec /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$(kafka_bootstrap)" --describe --group "$group"
}

kafka_group_state() {
  local group="$1"
  kafka_exec /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$(kafka_bootstrap)" --describe --group "$group" --state 2>/dev/null |
    awk '
      /^GROUP[[:space:]]/ {
        for (i = 1; i <= NF; i++) if ($i == "STATE") col = i
        next
      }
      col > 0 && $col != "" { print $col; exit }
    '
}

kafka_group_lag_total() {
  local group="$1" out
  out="$(kafka_group_describe "$group" 2>/dev/null)" || return 1
  printf '%s\n' "$out" | awk '
    /^GROUP[[:space:]]/ {
      for (i = 1; i <= NF; i++) if ($i == "LAG") col = i
      next
    }
    col > 0 && $col ~ /^[0-9]+$/ { total += $col }
    END { print total + 0 }
  '
}

# kafka_topic_end_offsets prints the sum of the latest offsets for a topic.
# A missing topic is reported as 0 so a never-used DLQ does not fail the drill.
kafka_topic_end_offsets() {
  local topic="$1" out
  if out="$(kafka_exec /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server "$(kafka_bootstrap)" --topic "$topic" --time -1 2>&1)"; then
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

# wait_kafka_group_stable polls a consumer group until it is Stable with lag 0.
wait_kafka_group_stable() {
  local group="$1" timeout_seconds="${2:-240}" deadline=$((SECONDS + ${2:-240}))
  local state="unknown" lag="unknown" out
  while :; do
    if out="$(kafka_group_describe "$group" 2>/dev/null)"; then
      lag="$(printf '%s\n' "$out" | awk '
        /^GROUP[[:space:]]/ {
          for (i = 1; i <= NF; i++) if ($i == "LAG") col = i
          next
        }
        col > 0 && $col ~ /^[0-9]+$/ { total += $col }
        END { print total + 0 }
      ')"
      state="$(kafka_group_state "$group" 2>/dev/null || true)"
      [[ -n "$state" ]] || state="unknown"
      if [[ "$lag" == "0" && "$state" == "Stable" ]]; then
        KAFKA_STATE_AFTER="$state"
        KAFKA_LAG_AFTER="$lag"
        return 0
      fi
    else
      # Do not reuse a stale lag from an earlier poll when the broker did not
      # answer: "unknown" is the honest state and the caller must fail.
      state="unknown"
      lag="unknown"
    fi
    if (( SECONDS >= deadline )); then
      KAFKA_STATE_AFTER="$state"
      KAFKA_LAG_AFTER="$lag"
      return 1
    fi
    sleep 2
  done
}

# ---------------------------------------------------------------------------
# MongoDB / PostgreSQL
# ---------------------------------------------------------------------------

discover_mongo_pod() {
  if [[ -n "${MONGO_POD:-}" ]]; then
    printf '%s' "$MONGO_POD"
    return 0
  fi
  kcn get pods -l 'app.kubernetes.io/name=mongo' --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

mongo_eval() {
  local db="$1" script="$2" pod
  pod="$(discover_mongo_pod || true)"
  [[ -n "$pod" ]] || k8s_fail "no MongoDB pod discovered; set MONGO_POD"
  MONGO_POD="$pod"
  kcn exec "$pod" -- mongosh "$db" --quiet --eval "$script" 2>/dev/null | tail -n 1 | tr -d '[:space:]'
}

# mongo_docs_since counts messages/inboxes/mention_inboxes created since an
# ISO timestamp. One SDK send can produce several documents, so callers gate on
# ">= ACKed sends", never exact equality.
mongo_docs_since() {
  local db="$1" since="$2"
  mongo_eval "$db" "
    const since = new Date('${since}');
    const d = db.getSiblingDB('${db}');
    print(
      d.getCollection('messages').countDocuments({created_at: {\$gte: since}}) +
      d.getCollection('inboxes').countDocuments({created_at: {\$gte: since}}) +
      d.getCollection('mention_inboxes').countDocuments({created_at: {\$gte: since}})
    );
  "
}

# mongo_duplicate_replies prints two counts since an ISO timestamp:
#   <duplicate message rows> <duplicate inbox rows>
# messages are grouped by client_msg_id; inboxes by (user_id, topic,
# client_msg_id). Empty IDs are ignored. The production unique indexes should
# keep both at zero.
mongo_duplicate_replies() {
  local db="$1" since="$2"
  mongo_eval "$db" "
    const since = new Date('${since}');
    const d = db.getSiblingDB('${db}');
    const messages = d.getCollection('messages').aggregate([
      {\$match: {created_at: {\$gte: since}, client_msg_id: {\$exists: true, \$ne: ''}}},
      {\$group: {_id: '\$client_msg_id', n: {\$sum: 1}}},
      {\$match: {n: {\$gt: 1}}},
      {\$count: 'duplicates'}
    ]).toArray();
    const inboxes = d.getCollection('inboxes').aggregate([
      {\$match: {created_at: {\$gte: since}, client_msg_id: {\$exists: true, \$ne: ''}}},
      {\$group: {_id: {user_id: '\$user_id', topic: '\$topic', client_msg_id: '\$client_msg_id'}, n: {\$sum: 1}}},
      {\$match: {n: {\$gt: 1}}},
      {\$count: 'duplicates'}
    ]).toArray();
    print(
      (messages.length ? messages[0].duplicates : 0) + ':' +
      (inboxes.length ? inboxes[0].duplicates : 0)
    );
  "
}

discover_postgres_pod() {
  if [[ -n "${POSTGRES_POD:-}" ]]; then
    printf '%s' "$POSTGRES_POD"
    return 0
  fi
  kcn get pods -l 'app.kubernetes.io/name=postgres' --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

pg_query() {
  local sql="$1" pod
  pod="$(discover_postgres_pod || true)"
  [[ -n "$pod" ]] || k8s_fail "no PostgreSQL pod discovered; set POSTGRES_POD"
  POSTGRES_POD="$pod"
  kcn exec "$pod" -- psql -U nonoka -d nonoka -tAc "$sql" 2>/dev/null | tr -d '[:space:]'
}

# ---------------------------------------------------------------------------
# summary files
# ---------------------------------------------------------------------------

SUMMARY_GATES=()
SUMMARY_FAILURES=()
KAFKA_STATE_AFTER="${KAFKA_STATE_AFTER:-unknown}"
KAFKA_LAG_AFTER="${KAFKA_LAG_AFTER:-unknown}"

summary_reset() {
  SUMMARY_GATES=()
  SUMMARY_FAILURES=()
}

# summary_gate <name> <pass|fail|skip> <detail>
summary_gate() {
  local name="$1" status="$2" detail="${3:-}"
  # Gate records are TSV rows consumed by summary_write; keep every field on
  # one line so a JSON/multiline detail cannot bleed into the name/status.
  name="${name//$'\n'/ }"
  name="${name//$'\t'/ }"
  status="${status//$'\n'/ }"
  status="${status//$'\t'/ }"
  detail="${detail//$'\n'/ }"
  detail="${detail//$'\t'/ }"
  SUMMARY_GATES+=("${name}"$'\t'"${status}"$'\t'"${detail}")
  if [[ "$status" == "fail" ]]; then
    SUMMARY_FAILURES+=("${name}: ${detail}")
  fi
}

summary_failure() {
  SUMMARY_FAILURES+=("$1")
}

summary_status() {
  local entry status
  for entry in "${SUMMARY_GATES[@]:-}"; do
    status="$(cut -f2 <<<"$entry")"
    [[ "$status" == "fail" ]] && { echo fail; return 0; }
  done
  (( ${#SUMMARY_FAILURES[@]} > 0 )) && { echo fail; return 0; }
  echo pass
}

# summary_write <outdir> <scenario> [extra-json]
# Writes summary.json and summary.md. The caller is responsible for keeping the
# raw evidence (loadtest reports, metrics snapshots) in the same directory.
summary_write() {
  local outdir="$1" scenario="$2" extra="${3:-}"
  local gates_file failures_file status
  [[ -n "$extra" ]] || extra='{}'
  mkdir -p "$outdir"
  gates_file="$(mktemp "$outdir/.gates.XXXXXX")"
  failures_file="$(mktemp "$outdir/.failures.XXXXXX")"
  : >"$gates_file"
  : >"$failures_file"
  local entry name gate_status detail
  for entry in "${SUMMARY_GATES[@]:-}"; do
    [[ -n "$entry" ]] || continue
    name="$(cut -f1 <<<"$entry")"
    gate_status="$(cut -f2 <<<"$entry")"
    detail="$(cut -f3- <<<"$entry")"
    jq -nc --arg name "$name" --arg status "$gate_status" --arg detail "$detail" \
      '{name:$name,status:$status,detail:$detail}' >>"$gates_file"
  done
  for entry in "${SUMMARY_FAILURES[@]:-}"; do
    [[ -n "$entry" ]] || continue
    jq -nc --arg failure "$entry" '$failure' >>"$failures_file"
  done
  if ! jq -e . >/dev/null 2>&1 <<<"$extra"; then
    extra="{}"
  fi
  status="$(summary_status)"

  jq -n \
    --arg scenario "$scenario" \
    --arg status "$status" \
    --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --arg cluster "${CLUSTER_NAME:-nonoka-ha}" \
    --arg context "$(kube_context)" \
    --arg namespace "$(k8s_namespace)" \
    --arg release "$(k8s_release)" \
    --arg out_dir "$outdir" \
    --slurpfile gates "$gates_file" \
    --slurpfile failures "$failures_file" \
    --argjson extra "$extra" \
    '{
      scenario: $scenario,
      status: $status,
      generated_at: $generated_at,
      cluster: $cluster,
      context: $context,
      namespace: $namespace,
      release: $release,
      out_dir: $out_dir,
      gates: $gates,
      failures: $failures,
      evidence: $extra
    }' >"$outdir/summary.json"

  {
    echo "# ${scenario}"
    echo
    echo "- Status: **${status}**"
    echo "- Generated: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "- Cluster/context: \`${CLUSTER_NAME:-nonoka-ha}\` / \`$(kube_context)\`"
    echo "- Namespace/release: \`$(k8s_namespace)\` / \`$(k8s_release)\`"
    echo
    echo "## Gates"
    echo
    echo "| Gate | Result | Detail |"
    echo "| --- | --- | --- |"
    local escaped
    for entry in "${SUMMARY_GATES[@]:-}"; do
      [[ -n "$entry" ]] || continue
      name="$(cut -f1 <<<"$entry")"
      gate_status="$(cut -f2 <<<"$entry")"
      detail="$(cut -f3- <<<"$entry")"
      escaped="${detail//|/\\|}"
      printf '| %s | %s | %s |\n' "$name" "${gate_status^^}" "$escaped"
    done
    if (( ${#SUMMARY_FAILURES[@]} > 0 )); then
      echo
      echo "## Failures"
      echo
      local failure
      for failure in "${SUMMARY_FAILURES[@]}"; do
        echo "- $failure"
      done
    fi
    echo
    echo "## Evidence"
    echo
    echo '```json'
    jq . <<<"$extra"
    echo '```'
  } >"$outdir/summary.md"

  rm -f "$gates_file" "$failures_file"
  k8s_info "summary: $outdir/summary.json"
  k8s_info "summary: $outdir/summary.md"
}

# ---------------------------------------------------------------------------
# load generators (SDK + agent)
# ---------------------------------------------------------------------------

ensure_go_binary() {
  local out="$1" pkg="$2"
  mkdir -p "$(dirname -- "$out")"
  (cd "$K8S_LIB_ROOT" && go build -o "$out" "$pkg")
}

ensure_loadtest_binary() {
  ensure_go_binary "${LOADTEST_BIN:-$K8S_LIB_ROOT/bin/loadtest}" ./test/loadtest
}

ensure_agent_load_binary() {
  ensure_go_binary "${AGENT_LOAD_BIN:-$K8S_LIB_ROOT/bin/agent-load}" ./cmd/agent-load
}

gateway_reachable() {
  local url="${BASE_URL:-http://127.0.0.1:18000}"
  curl -fsS --max-time 5 "${url%/}/healthz" >/dev/null 2>&1
}

# setup_sdk_tokens <users> <tokens-file> <log-file>
setup_sdk_tokens() {
  local users="$1" tokens="$2" log="$3"
  if [[ -s "$tokens" ]]; then
    k8s_info "reusing token file $tokens"
    return 0
  fi
  k8s_info "registering/logging in $users SDK users (outside the measured window)"
  if ! "${LOADTEST_BIN:-$K8S_LIB_ROOT/bin/loadtest}" \
    -setup-only \
    -users "$users" \
    -setup-concurrency "${SETUP_CONCURRENCY:-8}" \
    -base-url "${BASE_URL:-http://127.0.0.1:18000}" \
    -timeout 10s \
    -tokens-out "$tokens" \
    >>"$log" 2>&1; then
    tail -n 40 "$log" >&2 || true
    return 1
  fi
}

LOAD_PID=""
LOAD_REPORT=""
LOAD_START_ISO=""
LOAD_JSON="{}"
LOAD_STARTED=0

# start_sdk_load <out.json> <log> <users> <rate> <warmup> <duration> <cooldown>
start_sdk_load() {
  local out="$1" log="$2" users="$3" rate="$4" warmup="$5" duration="$6" cooldown="$7"
  mkdir -p "$(dirname -- "$out")"
  LOAD_REPORT="$out"
  LOAD_START_ISO="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  k8s_info "starting SDK load: users=$users rate=$rate/s warmup=$warmup duration=$duration cooldown=$cooldown"
  "${LOADTEST_BIN:-$K8S_LIB_ROOT/bin/loadtest}" \
    -mode sdk \
    -users "$users" \
    -msg-rate "$rate" \
    -warmup "$warmup" \
    -duration "$duration" \
    -cooldown "$cooldown" \
    -gateways "${WS_URL:-ws://127.0.0.1:18000/ws}" \
    -base-url "${BASE_URL:-http://127.0.0.1:18000}" \
    -tokens-file "${TOKENS_FILE:?TOKENS_FILE must be set}" \
    -out "$LOAD_REPORT" \
    >"$log" 2>&1 &
  LOAD_PID=$!
  LOAD_STARTED=1
  sleep 1
  if ! kill -0 "$LOAD_PID" 2>/dev/null; then
    tail -n 40 "$log" >&2 || true
    return 1
  fi
  k8s_info "load generator pid=$LOAD_PID log=$log"
}

wait_sdk_load() {
  local status=0
  (( LOAD_STARTED == 1 )) || return 0
  k8s_info "waiting for the load generator"
  if ! wait "$LOAD_PID"; then
    status=1
  fi
  LOAD_PID=""
  LOAD_STARTED=0
  if (( status != 0 )); then
    return 1
  fi
  [[ -s "$LOAD_REPORT" ]] || return 1
  LOAD_JSON="$(cat "$LOAD_REPORT")"
  jq -e . >/dev/null 2>&1 <<<"$LOAD_JSON"
}

# sdk_load_summary returns the common load fields as JSON.
sdk_load_summary() {
  local total_sent total_acked reconnects send_failures ack_pct
  total_sent="$(jq -r '.total_sent // 0' <<<"$LOAD_JSON")"
  total_acked="$(jq -r '.total_acked // 0' <<<"$LOAD_JSON")"
  reconnects="$(jq -r '.reconnects // 0' <<<"$LOAD_JSON")"
  send_failures="$(jq -r '.send_failures // 0' <<<"$LOAD_JSON")"
  ack_pct="$(awk -v a="$total_acked" -v s="$total_sent" \
    'BEGIN { if (s <= 0) print 0; else printf "%.2f", a * 100 / s }')"
  jq -n \
    --argjson total_sent "$(num_or_zero "$total_sent")" \
    --argjson total_acked "$(num_or_zero "$total_acked")" \
    --argjson ack_ratio_pct "$ack_pct" \
    --argjson reconnects "$(num_or_zero "$reconnects")" \
    --argjson send_failures "$(num_or_zero "$send_failures")" \
    '{total_sent:$total_sent,total_acked:$total_acked,
      ack_ratio_pct:$ack_ratio_pct,reconnects:$reconnects,
      send_failures:$send_failures}'
}

stop_load() {
  if (( LOAD_STARTED == 1 )) && [[ -n "$LOAD_PID" ]] && kill -0 "$LOAD_PID" 2>/dev/null; then
    k8s_info "stopping load generator pid=$LOAD_PID"
    kill -TERM "$LOAD_PID" 2>/dev/null || true
    wait "$LOAD_PID" 2>/dev/null || true
  fi
  LOAD_PID=""
  LOAD_STARTED=0
}
