#!/usr/bin/env bash
#
# k8s-bench-test.sh — cluster-free self-test for scripts/k8s-bench.sh.
#
# It checks syntax, scenario parsing, dry-run output, required environment
# validation and the default report path. It never calls kubectl, Docker,
# kind, curl, Go or the Kubernetes API.
#
# Usage (no Makefile target required):
#   ./scripts/k8s-bench-test.sh
#   bash scripts/k8s-bench-test.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
BENCH="$ROOT/scripts/k8s-bench.sh"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/nonoka-k8s-bench-test.XXXXXX")"
FAILURES=0
CHECKS=0
LAST_RC=0
LAST_OUT=""
LAST_ERR=""

cleanup() {
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

pass() {
  local name="$1"
  CHECKS=$((CHECKS + 1))
  echo "ok $CHECKS - $name"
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

assert_success() {
  local name="$1" out="$2" err="$3"
  if [[ -s "$err" ]]; then
    failed "$name" "unexpected stderr:
$(cat "$err")"
  else
    pass "$name"
  fi
}

assert_failure() {
  local name="$1" rc="$2" out="$3" err="$4" pattern="$5"
  if (( rc == 0 )); then
    failed "$name" "expected non-zero exit, got 0"
    return
  fi
  if ! grep -Fq -- "$pattern" "$err"; then
    failed "$name" "stderr does not contain '$pattern':
$(cat "$err")"
    return
  fi
  pass "$name"
}

assert_contains() {
  local name="$1" file="$2" pattern="$3"
  if grep -Fq -- "$pattern" "$file"; then
    pass "$name"
  else
    failed "$name" "output does not contain '$pattern':
$(cat "$file")"
  fi
}

assert_not_contains() {
  local name="$1" file="$2" pattern="$3"
  if grep -Fq -- "$pattern" "$file"; then
    failed "$name" "output unexpectedly contains '$pattern'"
  else
    pass "$name"
  fi
}

assert_matches() {
  local name="$1" file="$2" regex="$3"
  if grep -Eq -- "$regex" "$file"; then
    pass "$name"
  else
    failed "$name" "output does not match /$regex/:
$(cat "$file")"
  fi
}

# run_bench <name> <command...>
# The command is usually `env VAR=... "$BENCH" ...` so environment overrides
# are scoped to this invocation and LAST_* stay in the current shell.
run_bench() {
  local name="$1"
  shift
  LAST_OUT="$TMP_DIR/$name.out"
  LAST_ERR="$TMP_DIR/$name.err"
  set +e
  "$@" >"$LAST_OUT" 2>"$LAST_ERR"
  LAST_RC=$?
  set -e
}

# ---------------------------------------------------------------------------
# 1. Syntax
# ---------------------------------------------------------------------------
if bash -n "$BENCH"; then
  pass "k8s-bench.sh passes bash -n"
else
  failed "k8s-bench.sh passes bash -n"
fi

# A copy without scripts/lib/k8s.sh must fail before any cluster call. This
# also proves the library check is not accidentally skipped by a dry run.
NO_LIB_DIR="$TMP_DIR/no-lib"
mkdir -p "$NO_LIB_DIR/scripts"
cp "$BENCH" "$NO_LIB_DIR/scripts/k8s-bench.sh"
chmod +x "$NO_LIB_DIR/scripts/k8s-bench.sh"
run_bench no-lib "$NO_LIB_DIR/scripts/k8s-bench.sh"
assert_failure "missing scripts/lib/k8s.sh fails clearly" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" \
  "scripts/lib/k8s.sh is missing"

# ---------------------------------------------------------------------------
# 2. Dry-run without a cluster, with kubectl/docker stubs that prove no
#    cluster/Docker call is made.
# ---------------------------------------------------------------------------
FAKE_BIN="$TMP_DIR/fakebin"
mkdir -p "$FAKE_BIN"
cat >"$FAKE_BIN/kubectl" <<'EOF'
#!/usr/bin/env bash
echo "kubectl was called" >>"${KUBECTL_MARKER:?}"
exit 99
EOF
cat >"$FAKE_BIN/docker" <<'EOF'
#!/usr/bin/env bash
echo "docker was called" >>"${KUBECTL_MARKER:?}"
exit 99
EOF
chmod +x "$FAKE_BIN/kubectl" "$FAKE_BIN/docker"

MARKER="$TMP_DIR/forbidden-call.marker"
run_bench default env DRY_RUN=1 KUBECTL_MARKER="$MARKER" PATH="$FAKE_BIN:$PATH" "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "default DRY_RUN=1 exits 0 without cluster calls" "$OUT" "$ERR"
else
  failed "default DRY_RUN=1 exits 0 without cluster calls" "rc=$LAST_RC
$(cat "$ERR")"
fi
if [[ -e "$MARKER" ]]; then
  failed "DRY_RUN=1 never invokes kubectl/docker" "$(cat "$MARKER")"
else
  pass "DRY_RUN=1 never invokes kubectl/docker"
fi
assert_contains "default plan includes smoke" "$OUT" "smoke"
assert_contains "default plan includes p2p-100" "$OUT" "p2p-100"
assert_not_contains "default plan excludes stress-only p2p-300" "$OUT" "p2p-300"
assert_contains "default plan includes group-100" "$OUT" "group-100"
assert_contains "default plan includes reconnect-storm" "$OUT" "reconnect-storm"
assert_contains "default plan includes agent-32" "$OUT" "agent-32"
assert_not_contains "default plan excludes opt-in group-1000" "$OUT" "group-1000"
assert_not_contains "default plan excludes opt-in ack-50k" "$OUT" "ack-50k"
assert_contains "default plan is sustainable" "$OUT" "BENCH_MODE=sustainable"
assert_matches "sustainable group-100 defaults to rate 0.25" "$OUT" \
  'group-100 +kind=group +mode=raw +users=100 +rate=0\.25'
assert_matches "sustainable agent-32 defaults to rate 0.1" "$OUT" \
  'agent-32 +kind=agent +mode=agent +users=32 +rate=0\.1'
assert_matches "sustainable p2p-100 uses the SDK" "$OUT" \
  'p2p-100 +kind=p2p +mode=sdk'
assert_matches "default deficit gate is 5% except reconnect-storm" "$OUT" \
  'smoke +kind=p2p +mode=raw.*deficit_max=5%'
assert_matches "reconnect-storm allows a 25% deficit" "$OUT" \
  'reconnect-storm +kind=reconnect +mode=sdk.*deficit_max=25%'
assert_contains "default plan enables SDK pipeline" "$OUT" "SDK_PIPELINE=1 SDK_INFLIGHT=32"
assert_matches "default OUT_DIR uses test/loadtest/reports/k8s-bench-<timestamp>" "$OUT" \
  'test/loadtest/reports/k8s-bench-[0-9]{8}-[0-9]{6}'

run_bench stress-default env DRY_RUN=1 BENCH_MODE=stress "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "BENCH_MODE=stress default dry run exits 0" "$OUT" "$ERR"
else
  failed "BENCH_MODE=stress default dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "stress default plan is stress" "$OUT" "BENCH_MODE=stress"
assert_contains "stress default plan includes p2p-300" "$OUT" "p2p-300"
assert_not_contains "stress default plan excludes p2p-100" "$OUT" "p2p-100"
assert_matches "stress group-100 defaults to rate 1.0" "$OUT" \
  'group-100 +kind=group +mode=raw +users=100 +rate=1'
assert_matches "stress agent-32 defaults to rate 0.5" "$OUT" \
  'agent-32 +kind=agent +mode=agent +users=32 +rate=0\.5'

run_bench sdk-off env DRY_RUN=1 SDK_PIPELINE=0 SDK_INFLIGHT=8 "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "SDK_PIPELINE=0/SDK_INFLIGHT=8 dry run exits 0" "$OUT" "$ERR"
else
  failed "SDK_PIPELINE=0/SDK_INFLIGHT=8 dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "SDK flags are overridable in the plan" "$OUT" "SDK_PIPELINE=0 SDK_INFLIGHT=8"

run_bench profile env DRY_RUN=1 PROFILE=1 PROFILE_SECONDS=20 \
  OBSERVABILITY_PPROF_TOKEN=super-secret-token SCENARIOS=smoke "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "PROFILE=1 dry run exits 0" "$OUT" "$ERR"
else
  failed "PROFILE=1 dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "profile plan shows the sample window" "$OUT" \
  "PROFILE=1 PROFILE_SECONDS=20"
assert_contains "profile plan reports a token without printing it" "$OUT" \
  "set via OBSERVABILITY_PPROF_TOKEN"
assert_not_contains "profile plan never prints the pprof token" "$OUT" \
  "super-secret-token"

run_bench cgroup-off env DRY_RUN=1 CAPTURE_CGROUP=0 SCENARIOS=smoke "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "CAPTURE_CGROUP=0 dry run exits 0" "$OUT" "$ERR"
else
  failed "CAPTURE_CGROUP=0 dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "cgroup evidence can be disabled in the plan" "$OUT" "CAPTURE_CGROUP=0"

run_bench deficit-override env DRY_RUN=1 MAX_SENT_DEFICIT_PCT=10 "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "MAX_SENT_DEFICIT_PCT=10 dry run exits 0" "$OUT" "$ERR"
else
  failed "MAX_SENT_DEFICIT_PCT=10 dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "explicit deficit threshold is applied to every scenario" "$OUT" \
  "10% for every scenario (explicit override)"
assert_matches "reconnect-storm follows the explicit deficit override" "$OUT" \
  'reconnect-storm .*deficit_max=10%'

# ---------------------------------------------------------------------------
# 3. Scenario selection and parsing
# ---------------------------------------------------------------------------
run_bench p2p env DRY_RUN=1 BENCH_MODE=stress SCENARIOS=p2p-300 "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "BENCH_MODE=stress SCENARIOS=p2p-300 dry run exits 0" "$OUT" "$ERR"
else
  failed "BENCH_MODE=stress SCENARIOS=p2p-300 dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "SCENARIOS=p2p-300 includes p2p-300" "$OUT" "p2p-300"
assert_not_contains "SCENARIOS=p2p-300 excludes smoke" "$OUT" "smoke"

run_bench p2p100 env DRY_RUN=1 SCENARIOS=p2p-100 "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "SCENARIOS=p2p-100 dry run exits 0" "$OUT" "$ERR"
else
  failed "SCENARIOS=p2p-100 dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_matches "p2p-100 plan uses SDK pipeline defaults" "$OUT" \
  'p2p-100 +kind=p2p +mode=sdk +users=100 +rate=1 .*deficit_max=5%'

run_bench spaced env DRY_RUN=1 SCENARIOS='smoke, p2p-100' "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "SCENARIOS accepts spaces around commas" "$OUT" "$ERR"
else
  failed "SCENARIOS accepts spaces around commas" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "spaced list includes smoke" "$OUT" "smoke"
assert_contains "spaced list includes p2p-100" "$OUT" "p2p-100"

run_bench all env DRY_RUN=1 SCENARIOS=all "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "SCENARIOS=all dry run exits 0" "$OUT" "$ERR"
else
  failed "SCENARIOS=all dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "SCENARIOS=all auto-selects the stress profile" "$OUT" "BENCH_MODE=stress"
# Group mode must explicitly pass the WebSocket endpoint; -base-url only covers
# HTTP login/setup, and the raw client otherwise defaults to localhost:8000.
if awk '/^run_group_scenario\(\)/,/^}/' "$BENCH" | grep -F -- '-gateways "$WS_URL"' >/dev/null; then
  pass "group scenario passes -gateways"
else
  failed "group scenario passes -gateways"
fi

for scenario in smoke p2p-100 p2p-300 group-100 group-1000 ack-50k reconnect-storm agent-32; do
  assert_contains "SCENARIOS=all includes $scenario" "$OUT" "$scenario"
done

run_bench optin env DRY_RUN=1 BENCH_MODE=stress SCENARIOS=group-1000,ack-50k "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "opt-in scenarios run when explicitly selected" "$OUT" "$ERR"
else
  failed "opt-in scenarios run when explicitly selected" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "opt-in list includes group-1000" "$OUT" "group-1000"
assert_contains "opt-in list includes ack-50k" "$OUT" "ack-50k"

run_bench make-args "$BENCH" DRY_RUN=1 BENCH_MODE=stress SCENARIOS=p2p-300
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "Makefile-style KEY=VALUE arguments work" "$OUT" "$ERR"
else
  failed "Makefile-style KEY=VALUE arguments work" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "Makefile-style args select p2p-300" "$OUT" "p2p-300"
assert_not_contains "Makefile-style args do not include smoke" "$OUT" "smoke"

run_bench bogus env DRY_RUN=1 SCENARIOS=bogus "$BENCH"
assert_failure "unknown scenario fails" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" "unknown scenario 'bogus'"

run_bench sustainable-stress-probe env DRY_RUN=1 SCENARIOS=p2p-300 "$BENCH"
assert_failure "stress-only scenario requires BENCH_MODE=stress" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" \
  "p2p-300 is a stress probe; set BENCH_MODE=stress"

run_bench all-conflict env DRY_RUN=1 BENCH_MODE=sustainable SCENARIOS=all "$BENCH"
assert_failure "SCENARIOS=all rejects an explicit sustainable mode" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" \
  "SCENARIOS=all includes stress-only scenarios"

# The deficit gate must be real code: dry runs cannot exercise a load report,
# so assert the gate and its saturated (exit 2) branch are present.
assert_contains "k8s-bench.sh defines the offered_load_delivered gate" "$BENCH" \
  "offered_load_delivered"
assert_contains "k8s-bench.sh reports stress saturation" "$BENCH" '"saturated"'
if awk '/^run_sdk_scenario\(\)/,/^}/' "$BENCH" | grep -F -- '-sdk-pipeline' >/dev/null; then
  pass "SDK scenarios pass -sdk-pipeline"
else
  failed "SDK scenarios pass -sdk-pipeline"
fi
if awk '/^run_sdk_scenario\(\)/,/^}/' "$BENCH" | grep -F -- '-sdk-inflight' >/dev/null; then
  pass "SDK scenarios pass -sdk-inflight"
else
  failed "SDK scenarios pass -sdk-inflight"
fi
assert_contains "k8s-bench.sh captures the node cAdvisor proxy" "$BENCH" \
  "/api/v1/nodes/\${node}/proxy/metrics/cadvisor"
assert_contains "k8s-bench.sh captures CPU profiles" "$BENCH" \
  "/debug/pprof/profile?seconds="
assert_contains "k8s-bench.sh includes the resource evidence gate" "$BENCH" \
  "resource_evidence"
assert_contains "k8s-bench.sh writes resources.json" "$BENCH" \
  "resources.json"

# Exercise the real gate function (extracted from the script) with synthetic
# reports. This proves the pass/fail/saturated status transitions, not just
# that the gate name exists.
GATE_HARNESS="$TMP_DIR/gate-harness.sh"
{
  echo '#!/usr/bin/env bash'
  echo 'set -euo pipefail'
  sed -n '/^is_uint()/p' "$BENCH"
  sed -n '/^is_number()/p' "$BENCH"
  echo 'BENCH_GATE_NAMES=(); BENCH_GATE_STATUSES=(); BENCH_GATE_DETAILS=()'
  echo 'add_gate() { BENCH_GATE_NAMES+=("$1"); BENCH_GATE_STATUSES+=("$2"); BENCH_GATE_DETAILS+=("$3"); }'
  sed -n '/^evaluate_offered_load_gate()/,/^}/p' "$BENCH"
  cat <<'EOF'
run_case() {
  local mode="$1" max="$2" expected="$3" sent="$4" file
  BENCH_MODE="$mode"
  SC_DEFICIT_PCT="$max"
  SCENARIO_NAME="gate-harness"
  BENCH_GATE_NAMES=(); BENCH_GATE_STATUSES=(); BENCH_GATE_DETAILS=()
  file="$(mktemp "${TMPDIR:-/tmp}/nonoka-gate-case.XXXXXX")"
  printf '{"expected_sends":%s,"total_sent":%s}\n' "$expected" "$sent" >"$file"
  evaluate_offered_load_gate "$file"
  printf '%s %s %s %s\n' "$mode" "$expected" "$sent" "${BENCH_GATE_STATUSES[0]}"
  rm -f "$file"
}
run_case sustainable 5 1000 960
run_case sustainable 5 1000 900
run_case stress 5 1000 900
run_case stress 5 1000 960
run_case sustainable 5 0 0
EOF
} >"$GATE_HARNESS"
set +e
bash "$GATE_HARNESS" >"$TMP_DIR/gate.out" 2>"$TMP_DIR/gate.err"
GATE_RC=$?
set -e
if (( GATE_RC == 0 )); then
  pass "deficit gate harness runs"
else
  failed "deficit gate harness runs" "rc=$GATE_RC
$(cat "$TMP_DIR/gate.err")"
fi
assert_contains "deficit gate passes a 4% sustainable deficit" "$TMP_DIR/gate.out" \
  "sustainable 1000 960 pass"
assert_contains "deficit gate fails a 10% sustainable deficit" "$TMP_DIR/gate.out" \
  "sustainable 1000 900 fail"
assert_contains "deficit gate marks a 10% stress deficit saturated" "$TMP_DIR/gate.out" \
  "stress 1000 900 saturated"
assert_contains "deficit gate still passes a 4% stress deficit" "$TMP_DIR/gate.out" \
  "stress 1000 960 pass"
assert_contains "deficit gate skips when expected_sends is zero" "$TMP_DIR/gate.out" \
  "sustainable 0 0 skip"

# Exercise the resource gate with synthetic summaries. High throttling must
# stay a pass: throttling is evidence, not an application regression.
RESOURCE_HARNESS="$TMP_DIR/resource-harness.sh"
{
  echo '#!/usr/bin/env bash'
  echo 'set -euo pipefail'
  echo 'BENCH_GATE_NAMES=(); BENCH_GATE_STATUSES=(); BENCH_GATE_DETAILS=()'
  echo 'add_gate() { BENCH_GATE_NAMES+=("$1"); BENCH_GATE_STATUSES+=("$2"); BENCH_GATE_DETAILS+=("$3"); }'
  sed -n '/^resource_gate()/,/^}/p' "$BENCH"
  cat <<'EOF'
run_case() {
  local name="$1" file="$2"
  BENCH_GATE_NAMES=(); BENCH_GATE_STATUSES=(); BENCH_GATE_DETAILS=()
  resource_gate "$file"
  printf '%s %s %s\n' "$name" "${BENCH_GATE_STATUSES[0]}" "${BENCH_GATE_DETAILS[0]}"
}
EOF
} >"$RESOURCE_HARNESS"
mkdir -p "$TMP_DIR/resources/pass" "$TMP_DIR/resources/skip" "$TMP_DIR/resources/missing"
cat >"$TMP_DIR/resources/pass/resources.json" <<'EOF'
{
  "status": "pass",
  "reason": "captured cAdvisor evidence for: gateway, msgworker",
  "captured_components": ["gateway", "msgworker"],
  "components": {
    "gateway": {"cpu_actual_pct_of_limit_max": 180.0, "cpu_throttled_ratio_max": 0.42},
    "msgworker": {"cpu_actual_pct_of_limit_max": 96.0, "cpu_throttled_ratio_max": 0.31}
  }
}
EOF
cat >"$TMP_DIR/resources/skip/resources.json" <<'EOF'
{"status":"skip","reason":"kubelet /metrics/cadvisor before/after snapshots were unavailable","components":{}}
EOF
cat >>"$RESOURCE_HARNESS" <<EOF
run_case throttled "$TMP_DIR/resources/pass"
run_case unavailable "$TMP_DIR/resources/skip"
run_case missing "$TMP_DIR/resources/missing"
EOF
set +e
bash "$RESOURCE_HARNESS" >"$TMP_DIR/resources.out" 2>"$TMP_DIR/resources.err"
RESOURCE_RC=$?
set -e
if (( RESOURCE_RC == 0 )); then
  pass "resource gate harness runs"
else
  failed "resource gate harness runs" "rc=$RESOURCE_RC
$(cat "$TMP_DIR/resources.err")"
fi
assert_contains "resource gate passes captured evidence even when throttled" "$TMP_DIR/resources.out" \
  "throttled pass"
assert_contains "resource gate marks unavailable cAdvisor evidence skipped" "$TMP_DIR/resources.out" \
  "unavailable skip"
assert_contains "resource gate marks missing resources.json skipped" "$TMP_DIR/resources.out" \
  "missing skip"
assert_not_contains "resource gate never fails a throttled healthy run" "$TMP_DIR/resources.out" \
  "throttled fail"

# ---------------------------------------------------------------------------
# 4. Required environment and validation
# ---------------------------------------------------------------------------
run_bench empty-cluster env DRY_RUN=1 CLUSTER_NAME= "$BENCH"
assert_failure "empty CLUSTER_NAME fails" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" "CLUSTER_NAME must not be empty"

run_bench empty-scenarios env DRY_RUN=1 SCENARIOS= "$BENCH"
assert_failure "empty SCENARIOS fails" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" "SCENARIOS must not be empty"

run_bench empty-kafka-group env DRY_RUN=1 KAFKA_GROUP= "$BENCH"
assert_failure "empty KAFKA_GROUP fails" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" "KAFKA_GROUP must not be empty"

run_bench bad-min-nodes env DRY_RUN=1 MIN_NODES=0 "$BENCH"
assert_failure "MIN_NODES=0 fails" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" "MIN_NODES must be >= 1"

run_bench bad-auto-ack env DRY_RUN=1 SCENARIOS=group-100 AUTO_ACK=maybe "$BENCH"
assert_failure "invalid AUTO_ACK fails" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" "AUTO_ACK must be 0/1 or true/false"

run_bench bad-shards env DRY_RUN=1 SCENARIOS=group-100 SHARDS=200 "$BENCH"
assert_failure "group shards greater than users fails" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" "must be >= shards"

run_bench bad-mode env DRY_RUN=1 BENCH_MODE=fast "$BENCH"
assert_failure "invalid BENCH_MODE fails" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" \
  "BENCH_MODE must be sustainable or stress"

run_bench bad-deficit env DRY_RUN=1 MAX_SENT_DEFICIT_PCT=101 "$BENCH"
assert_failure "MAX_SENT_DEFICIT_PCT above 100 fails" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" \
  "MAX_SENT_DEFICIT_PCT must be between 0 and 100"

run_bench bad-sdk-pipeline env DRY_RUN=1 SDK_PIPELINE=2 "$BENCH"
assert_failure "SDK_PIPELINE must be 0/1" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" \
  "SDK_PIPELINE must be 0 or 1"

run_bench bad-sdk-inflight env DRY_RUN=1 SDK_INFLIGHT=-1 "$BENCH"
assert_failure "SDK_INFLIGHT must be non-negative" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" \
  "SDK_INFLIGHT must be a non-negative integer"

run_bench bad-profile env DRY_RUN=1 PROFILE=2 "$BENCH"
assert_failure "PROFILE must be 0/1" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" \
  "PROFILE must be 0 or 1"

run_bench bad-profile-seconds env DRY_RUN=1 PROFILE_SECONDS=0 "$BENCH"
assert_failure "PROFILE_SECONDS must be >= 1" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" \
  "PROFILE_SECONDS must be >= 1"

run_bench bad-cgroup env DRY_RUN=1 CAPTURE_CGROUP=yes "$BENCH"
assert_failure "CAPTURE_CGROUP must be 0/1" "$LAST_RC" "$LAST_OUT" "$LAST_ERR" \
  "CAPTURE_CGROUP must be 0 or 1"

# ---------------------------------------------------------------------------
# 5. Overrides and paths
# ---------------------------------------------------------------------------
CUSTOM_OUT="$TMP_DIR/custom-reports"
run_bench custom-out env DRY_RUN=1 OUT_DIR="$CUSTOM_OUT" SCENARIOS=agent-32 "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "custom OUT_DIR dry run exits 0" "$OUT" "$ERR"
else
  failed "custom OUT_DIR dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "custom OUT_DIR is printed" "$OUT" "output:            $CUSTOM_OUT"

run_bench reuse env DRY_RUN=1 BUILD=0 SKIP_SETUP=1 SCENARIOS=agent-32 "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "BUILD=0/SKIP_SETUP=1 dry run exits 0" "$OUT" "$ERR"
else
  failed "BUILD=0/SKIP_SETUP=1 dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "BUILD=0 is printed" "$OUT" "BUILD=0"
assert_contains "SKIP_SETUP=1 is printed" "$OUT" "SKIP_SETUP=1"

run_bench overrides env DRY_RUN=1 USERS=10 RATE=0.2 DURATION=30 WARMUP=2 COOLDOWN=3 SCENARIOS=smoke "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "load overrides dry run exits 0" "$OUT" "$ERR"
else
  failed "load overrides dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "users override is applied" "$OUT" "users=10"
assert_matches "duration override is normalized" "$OUT" 'duration=30s'
assert_contains "warmup override is normalized" "$OUT" "warmup=2s"
assert_contains "cooldown override is normalized" "$OUT" "cooldown=3s"

# ---------------------------------------------------------------------------
# 6. Help
# ---------------------------------------------------------------------------
run_bench help "$BENCH" --help
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "--help exits 0" "$OUT" "$ERR"
else
  failed "--help exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "--help prints usage" "$OUT" "Usage:"
assert_contains "--help documents DRY_RUN" "$OUT" "DRY_RUN=1"
assert_contains "--help documents BENCH_MODE" "$OUT" "BENCH_MODE"
assert_contains "--help documents MAX_SENT_DEFICIT_PCT" "$OUT" "MAX_SENT_DEFICIT_PCT"
assert_contains "--help documents SDK_PIPELINE" "$OUT" "SDK_PIPELINE"
assert_contains "--help documents FREEZE_HPA" "$OUT" "FREEZE_HPA"
assert_contains "--help documents CAPTURE_CGROUP" "$OUT" "CAPTURE_CGROUP"
assert_contains "--help documents PROFILE" "$OUT" "PROFILE=1"
assert_contains "--help documents OBSERVABILITY_PPROF_TOKEN" "$OUT" "OBSERVABILITY_PPROF_TOKEN"
assert_contains "--help documents saturation exit semantics" "$OUT" "saturated"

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
