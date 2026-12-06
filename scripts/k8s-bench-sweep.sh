#!/usr/bin/env bash
#
# k8s-bench-sweep.sh — msgworker CPU / concurrency sweep for the kind HA lab.
#
# It changes only the live Helm release (msgworker CPU requests/limits and the
# consumer_workers / group_batch_size / group_fanout_lanes config), runs one
# fixed group scenario per variant with scripts/k8s-bench.sh, then rolls the
# release back to its pre-sweep revision. It does not change chart defaults.
#
# SAFETY: DRY_RUN=1 is the default. Set DRY_RUN=0 to actually upgrade Helm and
# run the benchmark. The sweep needs tokens/group state from a previous
# `scripts/k8s-bench.sh` run because each variant uses SKIP_SETUP=1.
#
# Decision rule: do not change chart defaults or lab CPU values from a single
# sweep. Require a clear, repeatable improvement in P95/P99 and/or throughput
# at equal or lower throttle/deficit, reproduced on the same host and commit.
#
# Environment:
#   CLUSTER_NAME            kind cluster name                       (nonoka-ha)
#   KUBE_CONTEXT            kubectl context                         (kind-<cluster>)
#   NAMESPACE               lab namespace                           (nonoka)
#   RELEASE                 Helm release                            (nonoka)
#   CHART                   Helm chart                              (deploy/helm/nonoka-im)
#   BENCH_SCRIPT            benchmark script                        (scripts/k8s-bench.sh)
#   DRY_RUN                 print the plan only (1) or execute (0)  (1)
#   SWEEP_VARIANTS          comma-separated name:request:limit:     (baseline,cpu1,cpu2,cpu2-wide)
#                           workers:batch:lanes entries
#   SCENARIO                fixed scenario                          (group-100)
#   BENCH_MODE              benchmark mode                          (sustainable)
#   USERS / RATE            scenario overrides                      (100 / 0.5)
#   DURATION / WARMUP       scenario overrides                      (60s / 10s)
#   COOLDOWN / SHARDS       scenario overrides                      (15s / 1)
#   OUT_DIR                 reports             (test/loadtest/reports/k8s-bench-sweep-<ts>)
#   HELM_TIMEOUT            helm --wait timeout                     (10m)
#   ROLLOUT_TIMEOUT         kubectl rollout status timeout          (300s)
#
# Outputs per variant: <OUT_DIR>/<variant>/<scenario>/ (the normal
# k8s-bench.sh report tree, including resources.json). The sweep itself writes
# <OUT_DIR>/sweep.json, sweep.csv and summary.md.
#
# Usage:
#   DRY_RUN=1 ./scripts/k8s-bench-sweep.sh
#   DRY_RUN=0 ./scripts/k8s-bench-sweep.sh
#   DRY_RUN=1 RATE=1 DURATION=120s ./scripts/k8s-bench-sweep.sh
#   DRY_RUN=1 SWEEP_VARIANTS="baseline:200m:500m:16:16:4,cpu1:500m:1:16:16:4" ./scripts/k8s-bench-sweep.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

info() { echo "==> $*" >&2; }
warn() { echo "WARN: $*" >&2; }
fail() { echo "ERROR: $*" >&2; exit 1; }

apply_cli_env() {
  local arg
  for arg in "$@"; do
    case "$arg" in
      --*) ;;
      *=*) export "$arg" ;;
      *)
        fail "unknown argument '$arg'; use NAME=VALUE, --dry-run or --help"
        ;;
    esac
  done
}
apply_cli_env "$@"

CLUSTER_NAME="${CLUSTER_NAME-nonoka-ha}"
KUBE_CONTEXT="${KUBE_CONTEXT-kind-${CLUSTER_NAME}}"
NAMESPACE="${NAMESPACE-nonoka}"
RELEASE="${RELEASE-nonoka}"
CHART="${CHART-$ROOT/deploy/helm/nonoka-im}"
BENCH_SCRIPT="${BENCH_SCRIPT-$ROOT/scripts/k8s-bench.sh}"

DRY_RUN="${DRY_RUN:-1}"
SCENARIO="${SCENARIO-group-100}"
BENCH_MODE="${BENCH_MODE-sustainable}"
USERS="${USERS-100}"
RATE="${RATE-0.5}"
DURATION="${DURATION-60s}"
WARMUP="${WARMUP-10s}"
COOLDOWN="${COOLDOWN-15s}"
SHARDS="${SHARDS-1}"
OUT_DIR="${OUT_DIR-$ROOT/test/loadtest/reports/k8s-bench-sweep-$(date +%Y%m%d-%H%M%S)}"
HELM_TIMEOUT="${HELM_TIMEOUT:-10m}"
ROLLOUT_TIMEOUT="${ROLLOUT_TIMEOUT:-300s}"

# name:request:limit:consumer_workers:group_batch_size:group_fanout_lanes
SWEEP_VARIANTS="${SWEEP_VARIANTS-baseline:200m:500m:16:16:4,cpu1:500m:1:16:16:4,cpu2:1:2:16:16:4,cpu2-wide:1:2:32:32:8}"

VARIANT_NAMES=()
VARIANT_REQUESTS=()
VARIANT_LIMITS=()
VARIANT_WORKERS=()
VARIANT_BATCHES=()
VARIANT_LANES=()

ORIGINAL_REVISION=""
MSGWORKER_DEPLOYMENT=""
SWEEP_UPGRADED=0

usage() {
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'
}

is_uint() { [[ "${1:-}" =~ ^[0-9]+$ ]]; }
is_number() { [[ "${1:-}" =~ ^-?[0-9]+([.][0-9]+)?$ ]]; }

cpu_millis() {
  local value="$1"
  if [[ "$value" =~ ^([0-9]+)m$ ]]; then
    printf '%s' "${BASH_REMATCH[1]}"
    return 0
  fi
  if [[ "$value" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
    awk -v v="$value" 'BEGIN { printf "%.0f", v * 1000 }'
    return 0
  fi
  return 1
}

validate_env() {
  case "$DRY_RUN" in 0|1) ;; *) fail "DRY_RUN must be 0 or 1 (got '$DRY_RUN')" ;; esac
  case "$BENCH_MODE" in sustainable|stress) ;; *) fail "BENCH_MODE must be sustainable or stress" ;; esac
  [[ -n "$SCENARIO" ]] || fail "SCENARIO must not be empty"
  [[ -n "$CLUSTER_NAME" && -n "$KUBE_CONTEXT" && -n "$NAMESPACE" && -n "$RELEASE" ]] || \
    fail "cluster/context/namespace/release must not be empty"
  [[ -f "$CHART/Chart.yaml" ]] || fail "Helm chart not found at $CHART/Chart.yaml"
  [[ -x "$BENCH_SCRIPT" ]] || fail "benchmark script is missing or not executable: $BENCH_SCRIPT"
  [[ -n "$OUT_DIR" ]] || fail "OUT_DIR must not be empty"
  is_uint "$USERS" || fail "USERS must be a positive integer"
  (( USERS >= 2 )) || fail "USERS must be >= 2"
  is_number "$RATE" || fail "RATE must be a number"
  awk -v r="$RATE" 'BEGIN { exit !(r > 0) }' || fail "RATE must be > 0"
  [[ -n "$DURATION" && -n "$WARMUP" && -n "$COOLDOWN" ]] || \
    fail "DURATION/WARMUP/COOLDOWN must not be empty"
  is_uint "$SHARDS" && (( SHARDS >= 1 )) || fail "SHARDS must be >= 1"
  (( USERS >= SHARDS )) || fail "USERS ($USERS) must be >= SHARDS ($SHARDS)"
}

parse_variants() {
  VARIANT_NAMES=()
  VARIANT_REQUESTS=()
  VARIANT_LIMITS=()
  VARIANT_WORKERS=()
  VARIANT_BATCHES=()
  VARIANT_LANES=()

  local spec name request limit workers batch lanes request_ms limit_ms
  local pair key value existing
  while IFS= read -r spec || [[ -n "$spec" ]]; do
    spec="${spec//[[:space:]]/}"
    [[ -n "$spec" ]] || continue
    local IFS=':'
    # shellcheck disable=SC2206
    local -a fields=($spec)
    if (( ${#fields[@]} != 6 )); then
      fail "variant '$spec' must be name:request:limit:workers:batch:lanes"
    fi
    name="${fields[0]}"
    request="${fields[1]}"
    limit="${fields[2]}"
    workers="${fields[3]}"
    batch="${fields[4]}"
    lanes="${fields[5]}"
    [[ "$name" =~ ^[A-Za-z0-9._-]+$ ]] || fail "variant name '$name' is not a simple slug"
    for existing in "${VARIANT_NAMES[@]:-}"; do
      [[ "$existing" == "$name" ]] && fail "duplicate variant name '$name'"
    done
    request_ms="$(cpu_millis "$request")" || fail "variant '$name': invalid CPU request '$request'"
    limit_ms="$(cpu_millis "$limit")" || fail "variant '$name': invalid CPU limit '$limit'"
    (( request_ms > 0 )) || fail "variant '$name': CPU request must be > 0"
    (( limit_ms > 0 )) || fail "variant '$name': CPU limit must be > 0"
    (( limit_ms >= request_ms )) || \
      fail "variant '$name': CPU limit ($limit) must be >= request ($request)"
    for pair in "workers:$workers" "batch:$batch" "lanes:$lanes"; do
      key="${pair%%:*}"
      value="${pair#*:}"
      is_uint "$value" && (( value >= 1 )) || fail "variant '$name': $key must be >= 1"
    done
    VARIANT_NAMES+=("$name")
    VARIANT_REQUESTS+=("$request")
    VARIANT_LIMITS+=("$limit")
    VARIANT_WORKERS+=("$workers")
    VARIANT_BATCHES+=("$batch")
    VARIANT_LANES+=("$lanes")
  done < <(printf '%s\n' "$SWEEP_VARIANTS" | tr ',' '\n')
  (( ${#VARIANT_NAMES[@]} > 0 )) || fail "SWEEP_VARIANTS must contain at least one variant"
}

solve_msgworker_deployment() {
  kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" get deployment \
    -l 'app.kubernetes.io/name=nonoka-im,app.kubernetes.io/component=msgworker' \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

print_plan() {
  local i
  cat <<EOF
Nonoka IM msgworker CPU/concurrency sweep (dry run)
  cluster/context:   $CLUSTER_NAME / $KUBE_CONTEXT
  namespace/release: $NAMESPACE / $RELEASE
  chart:             $CHART
  benchmark:         $BENCH_SCRIPT
  output:            $OUT_DIR
  fixed scenario:    $SCENARIO BENCH_MODE=$BENCH_MODE users=$USERS rate=$RATE/s/user duration=$DURATION warmup=$WARMUP cooldown=$COOLDOWN shards=$SHARDS
  pprof/cgroup:      inherited from scripts/k8s-bench.sh (CAPTURE_CGROUP=1 by default)
  restore:           helm --kube-context $KUBE_CONTEXT -n $NAMESPACE rollback $RELEASE <pre-sweep-revision> --wait --timeout $HELM_TIMEOUT

  variants:
EOF
  for ((i = 0; i < ${#VARIANT_NAMES[@]}; i++)); do
    printf '    %d. %-12s request=%-6s limit=%-6s consumer_workers=%-3s group_batch_size=%-3s group_fanout_lanes=%s\n' \
      "$((i + 1))" "${VARIANT_NAMES[$i]}" "${VARIANT_REQUESTS[$i]}" \
      "${VARIANT_LIMITS[$i]}" "${VARIANT_WORKERS[$i]}" "${VARIANT_BATCHES[$i]}" \
      "${VARIANT_LANES[$i]}"
  done
  cat <<EOF

  Per variant:
    1. helm --kube-context $KUBE_CONTEXT -n $NAMESPACE upgrade $RELEASE $CHART --reuse-values \\
         --set msgworker.resources.requests.cpu=<request> \\
         --set msgworker.resources.limits.cpu=<limit> \\
         --set config.msgworker.msgworker.consumer_workers=<workers> \\
         --set config.msgworker.msgworker.group_batch_size=<batch> \\
         --set config.msgworker.msgworker.group_fanout_lanes=<lanes> \\
         --wait --timeout $HELM_TIMEOUT
    2. kubectl --context $KUBE_CONTEXT -n $NAMESPACE rollout status deployment/<msgworker> --timeout=$ROLLOUT_TIMEOUT
    3. env BUILD=0 SKIP_SETUP=1 FREEZE_HPA=1 BENCH_MODE=$BENCH_MODE SCENARIOS=$SCENARIO \\
         USERS=$USERS RATE=$RATE DURATION=$DURATION WARMUP=$WARMUP COOLDOWN=$COOLDOWN \\
         SHARDS=$SHARDS OUT_DIR=$OUT_DIR/<variant> \\
         $BENCH_SCRIPT

  Data: sweep.json, sweep.csv and summary.md under $OUT_DIR.
  Decision rule: data must show a clear, repeatable improvement in P95/P99 or throughput
  at equal or lower throttle/deficit before changing chart defaults or lab CPU values.
  One sweep on one kind host is not enough.

  DRY_RUN=1 made no cluster, Helm, benchmark or network calls.
EOF
}

preflight() {
  local tool
  for tool in helm kubectl jq awk; do
    command -v "$tool" >/dev/null 2>&1 || fail "$tool is required in PATH"
  done
  kubectl --context "$KUBE_CONTEXT" get namespace "$NAMESPACE" >/dev/null 2>&1 || \
    fail "namespace '$NAMESPACE' is not reachable with context '$KUBE_CONTEXT'; run make k8s-up first"
  ORIGINAL_REVISION="$(helm --kube-context "$KUBE_CONTEXT" -n "$NAMESPACE" status "$RELEASE" -o json 2>/dev/null |
    jq -r '.version // empty' 2>/dev/null || true)"
  is_uint "$ORIGINAL_REVISION" || fail "cannot read the current Helm revision for release '$RELEASE'"
  MSGWORKER_DEPLOYMENT="$(solve_msgworker_deployment || true)"
  [[ -n "$MSGWORKER_DEPLOYMENT" ]] || fail "cannot discover the msgworker Deployment in namespace '$NAMESPACE'"
  info "pre-sweep Helm revision: $ORIGINAL_REVISION (msgworker Deployment: $MSGWORKER_DEPLOYMENT)"
}

restore_release() {
  (( SWEEP_UPGRADED == 1 )) || return 0
  info "restoring Helm release '$RELEASE' to revision $ORIGINAL_REVISION"
  if helm --kube-context "$KUBE_CONTEXT" -n "$NAMESPACE" rollback "$RELEASE" \
    "$ORIGINAL_REVISION" --wait --timeout "$HELM_TIMEOUT" >/dev/null 2>&1; then
    SWEEP_UPGRADED=0
    info "Helm release restored"
  else
    warn "could not restore Helm release '$RELEASE' to revision $ORIGINAL_REVISION"
  fi
}

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  restore_release || true
  exit "$rc"
}
trap cleanup EXIT INT TERM

upgrade_variant() {
  local name="$1" request="$2" limit="$3" workers="$4" batch="$5" lanes="$6"
  info "variant $name: upgrading msgworker cpu=$request/$limit workers=$workers batch=$batch lanes=$lanes"
  SWEEP_UPGRADED=1
  helm --kube-context "$KUBE_CONTEXT" -n "$NAMESPACE" upgrade "$RELEASE" "$CHART" \
    --reuse-values \
    --set "msgworker.resources.requests.cpu=$request" \
    --set "msgworker.resources.limits.cpu=$limit" \
    --set "config.msgworker.msgworker.consumer_workers=$workers" \
    --set "config.msgworker.msgworker.group_batch_size=$batch" \
    --set "config.msgworker.msgworker.group_fanout_lanes=$lanes" \
    --wait --timeout "$HELM_TIMEOUT" >/dev/null
  kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" rollout status \
    "deployment/$MSGWORKER_DEPLOYMENT" --timeout="$ROLLOUT_TIMEOUT" >/dev/null
}

collect_variant() {
  local name="$1" request="$2" limit="$3" workers="$4" batch="$5" lanes="$6"
  local variant_dir="$OUT_DIR/$name"
  local summary_path="$variant_dir/$SCENARIO/summary.json"
  local bench_rc=0 summary_json='{}'
  mkdir -p "$variant_dir"

  set +e
  (cd "$ROOT" && env \
    BUILD=0 SKIP_SETUP=1 FREEZE_HPA=1 \
    BENCH_MODE="$BENCH_MODE" SCENARIOS="$SCENARIO" \
    USERS="$USERS" RATE="$RATE" DURATION="$DURATION" WARMUP="$WARMUP" \
    COOLDOWN="$COOLDOWN" SHARDS="$SHARDS" \
    OUT_DIR="$variant_dir" \
    "$BENCH_SCRIPT" >"$variant_dir/bench.log" 2>&1)
  bench_rc=$?
  set -e

  if [[ -s "$summary_path" ]]; then
    summary_json="$(cat "$summary_path")"
  fi

  jq -n \
    --arg variant "$name" \
    --arg request_cpu "$request" \
    --arg limit_cpu "$limit" \
    --argjson consumer_workers "$workers" \
    --argjson group_batch_size "$batch" \
    --argjson group_fanout_lanes "$lanes" \
    --argjson bench_exit "$bench_rc" \
    --arg scenario "$SCENARIO" \
    --arg bench_mode "$BENCH_MODE" \
    --arg users "$USERS" \
    --arg rate "$RATE" \
    --arg duration "$DURATION" \
    --arg warmup "$WARMUP" \
    --arg cooldown "$COOLDOWN" \
    --arg shards "$SHARDS" \
    --arg raw_dir "${variant_dir#"$OUT_DIR"/}" \
    --argjson summary "$summary_json" \
    '{
      variant:$variant,
      request_cpu:$request_cpu,
      limit_cpu:$limit_cpu,
      consumer_workers:$consumer_workers,
      group_batch_size:$group_batch_size,
      group_fanout_lanes:$group_fanout_lanes,
      scenario:$scenario,
      bench_mode:$bench_mode,
      users:($users|tonumber? // null),
      rate:($rate|tonumber? // null),
      duration:$duration,
      warmup:$warmup,
      cooldown:$cooldown,
      shards:($shards|tonumber? // null),
      bench_exit:$bench_exit,
      status:($summary.status // "missing"),
      p50_ms:($summary.headline.latency_p50_ms // null),
      p95_ms:($summary.headline.latency_p95_ms // null),
      p99_ms:($summary.headline.latency_p99_ms // null),
      sent:($summary.headline.sent // null),
      expected_sends:($summary.headline.expected_sends // null),
      deficit_pct:($summary.headline.sent_deficit_pct // null),
      kafka_lag:($summary.kafka.im_group.after.lag // null),
      kafka_state:($summary.kafka.im_group.after.state // null),
      resource_status:($summary.resources.status // "missing"),
      msgworker_util_max:($summary.resources.components.msgworker.cpu_actual_pct_of_limit_max // null),
      msgworker_throttle_max:($summary.resources.components.msgworker.cpu_throttled_ratio_max // null),
      msgworker_cores_sum:($summary.resources.components.msgworker.cpu_actual_cores_sum // null),
      msgworker_limit_sum:($summary.resources.components.msgworker.cpu_limit_cores_sum // null),
      msgworker_memory_bytes:($summary.resources.components.msgworker.memory_working_set_bytes_sum // null),
      raw_dir:$raw_dir
    }' >>"$OUT_DIR/results.ndjson"

  info "variant $name: bench exit=$bench_rc status=$(jq -r '.status' <<<"$summary_json" 2>/dev/null || echo missing)"
  if (( bench_rc == 0 )); then
    return 0
  fi
  if (( bench_rc == 2 )); then
    warn "variant $name completed with skipped gates or saturation (exit 2), not a pass"
    return 0
  fi
  warn "variant $name benchmark failed (exit $bench_rc); see $variant_dir/bench.log"
  return 0
}

write_reports() {
  local results="$OUT_DIR/results.ndjson"
  if [[ ! -s "$results" ]]; then
    printf '[]\n' >"$OUT_DIR/sweep.json"
  else
    jq -s . "$results" >"$OUT_DIR/sweep.json"
  fi

  jq -r '
    (["variant","request_cpu","limit_cpu","consumer_workers","group_batch_size","group_fanout_lanes",
      "scenario","bench_mode","status","bench_exit","p50_ms","p95_ms","p99_ms","sent","expected_sends",
      "deficit_pct","kafka_lag","kafka_state","resource_status","msgworker_util_max",
      "msgworker_throttle_max","msgworker_cores_sum","msgworker_limit_sum","msgworker_memory_bytes"] | @csv),
    (.[] | [.variant,.request_cpu,.limit_cpu,.consumer_workers,.group_batch_size,.group_fanout_lanes,
            .scenario,.bench_mode,.status,.bench_exit,.p50_ms,.p95_ms,.p99_ms,.sent,.expected_sends,
            .deficit_pct,.kafka_lag,.kafka_state,.resource_status,.msgworker_util_max,
            .msgworker_throttle_max,.msgworker_cores_sum,.msgworker_limit_sum,.msgworker_memory_bytes] | @csv)
  ' "$OUT_DIR/sweep.json" >"$OUT_DIR/sweep.csv"

  local generated
  generated="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  {
    echo "# msgworker CPU / concurrency sweep — $generated"
    echo
    echo "- Cluster/context: \`$CLUSTER_NAME\` / \`$KUBE_CONTEXT\`"
    echo "- Namespace/release: \`$NAMESPACE\` / \`$RELEASE\`"
    echo "- Fixed scenario: \`$SCENARIO\` BENCH_MODE=\`$BENCH_MODE\` users=$USERS rate=$RATE/s/user duration=$DURATION warmup=$WARMUP cooldown=$COOLDOWN shards=$SHARDS"
    echo "- Raw data: \`sweep.json\`, \`sweep.csv\`, per-variant directories"
    echo "- Restored Helm revision: $ORIGINAL_REVISION (rollback on exit/interrupt)"
    echo
    echo "> kind is a single Docker host with shared CPU/IO and lab single-replica dependencies. This is a relative tuning probe, not production capacity."
    echo
    echo "## Results"
    echo
    echo "| Variant | CPU req/limit | Workers | Batch | Lanes | Status | P50 ms | P95 ms | P99 ms | Deficit % | Kafka lag | MW util max | MW throttle max | P95 vs baseline |"
    echo "| --- | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    jq -r '
      . as $rows
      | ($rows[0] // null) as $base
      | def num: if . == null then "-"
                elif type == "number" then (((. * 100 | round) / 100) | tostring)
                else tostring end;
      def pct: if . == null then "-"
               elif type == "number" then ((((. * 10) | round) / 10) | tostring) + "%"
               else tostring end;
      def ratio_pct: if . == null then "-"
                     elif type == "number" then ((((. * 1000) | round) / 10) | tostring) + "%"
                     else tostring end;
      def delta($base; $value):
        if $base == null or $value == null or ($base | type) != "number" or ($value | type) != "number" or $base == 0
        then "-"
        else (((($value - $base) / $base) * 10000 | round) / 100 | tostring) + "%" end;
      $rows[] |
      [.variant, (.request_cpu + "/" + .limit_cpu), .consumer_workers, .group_batch_size,
       .group_fanout_lanes, .status, (.p50_ms | num), (.p95_ms | num), (.p99_ms | num),
       (.deficit_pct | num), (.kafka_lag | num), (.msgworker_util_max | pct),
       (.msgworker_throttle_max | ratio_pct), (delta($base.p95_ms; .p95_ms))]
      | @tsv
    ' "$OUT_DIR/sweep.json" | awk -F'\t' '{printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14}'
    echo
    echo "## Decision rule"
    echo
    echo "Data must show a clear, repeatable improvement before changing chart defaults or lab CPU values: lower P95/P99 or higher delivered throughput at equal or lower deficit/throttle, reproduced on the same host and commit. A single sweep, a saturated run, or a run with \`resource_evidence\` skipped is not evidence for a default change."
    echo
    echo "If latency rises together with throttling, the CPU limit is the constraint, not an application regression. If latency rises without throttling, look at dependencies, Kafka lag, MongoDB/PostgreSQL and the load generator before changing the chart."
    echo
    echo "## Per-variant reports"
    echo
    jq -r '.[] | "- `" + .variant + "`: `" + .raw_dir + "/" + .scenario + "/summary.md` (" + .status + ")"' \
      "$OUT_DIR/sweep.json"
    echo
    if [[ "$PROFILE_NOTE" == "1" ]]; then
      echo "CPU profiles were captured inside each benchmark run under \`<variant>/<scenario>/metrics/profiles/\`."
      echo
    fi
  } >"$OUT_DIR/summary.md"

  info "sweep summary: $OUT_DIR/summary.md"
  info "sweep JSON:    $OUT_DIR/sweep.json"
  info "sweep CSV:     $OUT_DIR/sweep.csv"
}

run_sweep() {
  mkdir -p "$OUT_DIR"
  : >"$OUT_DIR/results.ndjson"
  local i
  for ((i = 0; i < ${#VARIANT_NAMES[@]}; i++)); do
    upgrade_variant "${VARIANT_NAMES[$i]}" "${VARIANT_REQUESTS[$i]}" "${VARIANT_LIMITS[$i]}" \
      "${VARIANT_WORKERS[$i]}" "${VARIANT_BATCHES[$i]}" "${VARIANT_LANES[$i]}"
    collect_variant "${VARIANT_NAMES[$i]}" "${VARIANT_REQUESTS[$i]}" "${VARIANT_LIMITS[$i]}" \
      "${VARIANT_WORKERS[$i]}" "${VARIANT_BATCHES[$i]}" "${VARIANT_LANES[$i]}"
  done
  write_reports
}

parse_args() {
  while (( $# > 0 )); do
    case "$1" in
      --dry-run) DRY_RUN=1 ;;
      -h|--help) usage; exit 0 ;;
      *=*) ;; # already applied by apply_cli_env
      *) fail "unknown argument '$1'; use NAME=VALUE, --dry-run or --help" ;;
    esac
    shift
  done
}

main() {
  parse_args "$@"
  validate_env
  parse_variants
  PROFILE_NOTE="${PROFILE:-0}"
  if [[ "$DRY_RUN" == "1" ]]; then
    print_plan
    exit 0
  fi
  preflight
  run_sweep
}

PROFILE_NOTE="${PROFILE:-0}"
main "$@"
