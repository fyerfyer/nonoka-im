#!/usr/bin/env bash
#
# cgroup-summary-test.sh — cluster-free fixture test for
# scripts/lib/cgroup_summary.py.
#
# It writes synthetic kubelet /metrics/cadvisor dumps, runs the parser and
# asserts the resource-pressure JSON/Markdown. It never calls kubectl, Helm,
# Docker, kind or the Kubernetes API.
#
# Usage:
#   ./scripts/cgroup-summary-test.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
HELPER="$ROOT/scripts/lib/cgroup_summary.py"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/nonoka-cgroup-summary-test.XXXXXX")"
export PYTHONDONTWRITEBYTECODE=1
FAILURES=0
CHECKS=0

cleanup() {
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

pass() {
  CHECKS=$((CHECKS + 1))
  echo "ok $CHECKS - $1"
}

failed() {
  local name="$1" detail="${2:-}"
  CHECKS=$((CHECKS + 1))
  FAILURES=$((FAILURES + 1))
  echo "not ok $CHECKS - $name"
  if [[ -n "$detail" ]]; then
    printf '%s\n' "$detail" | sed 's/^/    /' >&2
  fi
}

assert_jq() {
  local name="$1" file="$2" filter="$3"
  if jq -e "$filter" "$file" >/dev/null 2>&1; then
    pass "$name"
  else
    failed "$name" "jq filter failed: $filter
$(cat "$file")"
  fi
}

assert_contains() {
  local name="$1" file="$2" pattern="$3"
  if grep -Fq -- "$pattern" "$file"; then
    pass "$name"
  else
    failed "$name" "missing '$pattern' in $file"
  fi
}

assert_not_contains() {
  local name="$1" file="$2" pattern="$3"
  if grep -Fq -- "$pattern" "$file"; then
    failed "$name" "unexpected '$pattern' in $file"
  else
    pass "$name"
  fi
}

write_fixture() {
  local dir="$1" gateway_after_usage="$2" include_gateway="$3"
  mkdir -p "$dir/cgroup"

  if [[ "$include_gateway" == "1" ]]; then
    cat >"$dir/cgroup/kind-worker-before.prom" <<'EOF'
# HELP container_cpu_usage_seconds_total Cumulative cpu time consumed in seconds.
# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 100
container_spec_cpu_quota{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 50000
container_spec_cpu_period{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 100000
container_cpu_cfs_periods_total{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 1000
container_cpu_cfs_throttled_periods_total{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 100
container_memory_working_set_bytes{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 104857600
container_cpu_usage_seconds_total{container="",id="/kubepods",image="",name="",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 999
container_cpu_usage_seconds_total{container="gateway",id="/kubepods/kube-system-1",image="x",name="coredns",namespace="kube-system",pod="coredns-1"} 777
EOF
  else
    : >"$dir/cgroup/kind-worker-before.prom"
  fi

  cat >"$dir/cgroup/kind-worker2-before.prom" <<'EOF'
container_cpu_usage_seconds_total{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 50
container_spec_cpu_quota{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 50000
container_spec_cpu_period{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 100000
container_cpu_cfs_periods_total{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 1000
container_cpu_cfs_throttled_periods_total{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 20
container_memory_working_set_bytes{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 209715200
EOF

  if [[ "$include_gateway" == "1" ]]; then
    cat >"$dir/cgroup/kind-worker-after.prom" <<EOF
container_cpu_usage_seconds_total{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} $gateway_after_usage
container_spec_cpu_quota{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 50000
container_spec_cpu_period{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 100000
container_cpu_cfs_periods_total{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 1600
container_cpu_cfs_throttled_periods_total{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 400
container_memory_working_set_bytes{container="gateway",id="/kubepods/gateway-1",image="nonoka-im:dev",name="nonoka-nonoka-im-gateway-abc",namespace="nonoka",pod="nonoka-nonoka-im-gateway-abc"} 115343360
EOF
  else
    : >"$dir/cgroup/kind-worker-after.prom"
  fi

  cat >"$dir/cgroup/kind-worker2-after.prom" <<'EOF'
container_cpu_usage_seconds_total{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 80
container_spec_cpu_quota{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 50000
container_spec_cpu_period{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 100000
container_cpu_cfs_periods_total{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 7000
container_cpu_cfs_throttled_periods_total{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 140
container_memory_working_set_bytes{container="msgworker",id="/kubepods/msgworker-1",image="nonoka-im:dev",name="nonoka-nonoka-im-msgworker-def",namespace="nonoka",pod="nonoka-nonoka-im-msgworker-def"} 220200960
EOF

  printf '{"before_unix": 1000, "after_unix": 1060}\n' >"$dir/cgroup/window.json"
}

run_helper() {
  local dir="$1"
  shift
  python3 "$HELPER" --scenario-dir "$dir" "$@" >"$dir/helper.out" 2>"$dir/helper.err"
}

# ---------------------------------------------------------------------------
# 1. Syntax / help
# ---------------------------------------------------------------------------
if python3 -m py_compile "$HELPER"; then
  pass "cgroup_summary.py compiles"
else
  failed "cgroup_summary.py compiles"
fi

# ---------------------------------------------------------------------------
# 2. Healthy evidence, including deliberate throttling
# ---------------------------------------------------------------------------
GOOD="$TMP_DIR/good"
write_fixture "$GOOD" 160 1
run_helper "$GOOD"
RES="$GOOD/resources.json"
MD="$GOOD/resources.md"
assert_jq "healthy fixture status is pass" "$RES" '.status == "pass"'
assert_jq "healthy fixture keeps both components" "$RES" \
  '.components | has("gateway") and has("msgworker")'
assert_jq "gateway CPU limit is 0.5 cores" "$RES" \
  '[.containers[] | select(.container == "gateway")][0].cpu_limit_cores == 0.5'
assert_jq "gateway actual cores use the cgroup delta over 60s" "$RES" \
  '[.containers[] | select(.container == "gateway")][0].cpu_actual_cores == 1'
assert_jq "gateway utilisation may exceed 100% under throttling" "$RES" \
  '[.containers[] | select(.container == "gateway")][0].cpu_actual_pct_of_limit == 200'
assert_jq "gateway throttled-period ratio is 300/600" "$RES" \
  '[.containers[] | select(.container == "gateway")][0].cpu_throttled_ratio == 0.5'
assert_jq "gateway memory working set is captured" "$RES" \
  '[.containers[] | select(.container == "gateway")][0].memory_working_set_bytes_after == 115343360'
assert_jq "msgworker actual cores and limit are captured" "$RES" \
  '[.containers[] | select(.container == "msgworker")][0]
   | (.cpu_limit_cores == 0.5 and .cpu_actual_cores == 0.5)'
assert_jq "msgworker throttle ratio is 120/6000" "$RES" \
  '[.containers[] | select(.container == "msgworker")][0].cpu_throttled_ratio == 0.02'
assert_jq "high throttling does not change status to fail" "$RES" '.status != "fail"'
assert_jq "pod-level container series are ignored" "$RES" \
  'all(.containers[]; .container != "" and .container != "POD")'
assert_jq "other namespaces are ignored" "$RES" \
  'all(.containers[]; (.pod | contains("coredns") | not))'
assert_jq "component summary exposes max throttle for the sweep" "$RES" \
  '.components.gateway.cpu_throttled_ratio_max == 0.5'
assert_contains "resources.md lists msgworker" "$MD" "msgworker"
assert_contains "resources.md calls throttling evidence, not a verdict" "$MD" \
  "resource-pressure evidence, not an application regression"
assert_not_contains "resources.md does not invent a fail status" "$MD" "Status: **fail**"

# ---------------------------------------------------------------------------
# 3. Restart/reset handling
# ---------------------------------------------------------------------------
RESET="$TMP_DIR/reset"
write_fixture "$RESET" 50 1
run_helper "$RESET"
assert_jq "a decreasing cgroup counter is reported as a reset" "$RESET/resources.json" \
  '[.containers[] | select(.container == "gateway")][0]
   | (.usage_reset_suspected == true and .cpu_actual_cores == null)'
assert_jq "reset evidence still passes the resource gate" "$RESET/resources.json" \
  '.status == "pass"'

# ---------------------------------------------------------------------------
# 4. Missing evidence never becomes a pass
# ---------------------------------------------------------------------------
MISSING_GW="$TMP_DIR/missing-gateway"
write_fixture "$MISSING_GW" 160 0
run_helper "$MISSING_GW"
assert_jq "missing gateway evidence is skip, not pass" "$MISSING_GW/resources.json" \
  '.status == "skip" and (.reason | contains("gateway"))'

NO_FILES="$TMP_DIR/no-files"
mkdir -p "$NO_FILES"
run_helper "$NO_FILES"
assert_jq "no cAdvisor snapshots is skip" "$NO_FILES/resources.json" \
  '.status == "skip" and (.reason | contains("cAdvisor"))'

NO_LIMIT="$TMP_DIR/no-limit"
write_fixture "$NO_LIMIT" 160 1
sed -i '/container_spec_cpu_quota{container="gateway"/d' \
  "$NO_LIMIT/cgroup/kind-worker-before.prom" "$NO_LIMIT/cgroup/kind-worker-after.prom"
run_helper "$NO_LIMIT"
assert_jq "CPU evidence without a limit is skip, not pass" "$NO_LIMIT/resources.json" \
  '.status == "skip" and (.reason | contains("gateway"))'

# ---------------------------------------------------------------------------
# Result
# ---------------------------------------------------------------------------
if (( FAILURES > 0 )); then
  echo
  echo "FAILED: $((CHECKS - FAILURES))/$CHECKS checks passed"
  exit 1
fi
echo
echo "PASS: $CHECKS checks"
