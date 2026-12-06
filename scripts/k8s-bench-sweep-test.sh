#!/usr/bin/env bash
#
# k8s-bench-sweep-test.sh — cluster-free self-test for
# scripts/k8s-bench-sweep.sh.
#
# It checks syntax, the default dry-run plan, the variant matrix, CPU/quantity
# validation and help output. It never calls a real Helm release, Kubernetes
# API, kind cluster, Docker or load generator.
#
# Usage:
#   ./scripts/k8s-bench-sweep-test.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
SWEEP="$ROOT/scripts/k8s-bench-sweep.sh"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/nonoka-k8s-sweep-test.XXXXXX")"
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

assert_failure() {
  local name="$1" rc="$2" err="$3" pattern="$4"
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

run_sweep() {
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
# 1. Syntax and default dry-run plan
# ---------------------------------------------------------------------------
if bash -n "$SWEEP"; then
  pass "k8s-bench-sweep.sh passes bash -n"
else
  failed "k8s-bench-sweep.sh passes bash -n"
fi

FAKE_BIN="$TMP_DIR/fakebin"
mkdir -p "$FAKE_BIN"
cat >"$FAKE_BIN/helm" <<'EOF'
#!/usr/bin/env bash
echo "helm $*" >>"${COMMAND_MARKER:?}"
exit 99
EOF
cat >"$FAKE_BIN/kubectl" <<'EOF'
#!/usr/bin/env bash
echo "kubectl $*" >>"${COMMAND_MARKER:?}"
exit 99
EOF
chmod +x "$FAKE_BIN/helm" "$FAKE_BIN/kubectl"
MARKER="$TMP_DIR/commands.marker"

run_sweep default env COMMAND_MARKER="$MARKER" PATH="$FAKE_BIN:$PATH" "$SWEEP"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  pass "default invocation is a dry run and exits 0"
else
  failed "default invocation is a dry run and exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
if [[ -e "$MARKER" ]]; then
  failed "default dry run never calls helm/kubectl" "$(cat "$MARKER")"
else
  pass "default dry run never calls helm/kubectl"
fi
assert_contains "plan announces dry run" "$OUT" "dry run"
assert_contains "plan includes baseline" "$OUT" "baseline"
assert_contains "plan includes cpu1" "$OUT" "cpu1"
assert_contains "plan includes cpu2" "$OUT" "cpu2"
assert_contains "plan includes cpu2-wide" "$OUT" "cpu2-wide"
assert_contains "baseline keeps 200m/500m" "$OUT" "request=200m   limit=500m"
assert_contains "cpu1 keeps 500m/1" "$OUT" "request=500m   limit=1 "
assert_contains "cpu2 keeps 1/2" "$OUT" "request=1      limit=2 "
assert_contains "cpu2-wide keeps 32 workers/batch/lanes" "$OUT" \
  "consumer_workers=32  group_batch_size=32  group_fanout_lanes=8"
assert_contains "fixed scenario is group-100" "$OUT" "group-100"
assert_contains "fixed scenario uses RATE=0.5" "$OUT" "rate=0.5/s/user"
assert_contains "fixed scenario uses 60s/10s/15s" "$OUT" \
  "duration=60s warmup=10s cooldown=15s"
assert_contains "plan uses BUILD=0 SKIP_SETUP=1 FREEZE_HPA=1" "$OUT" \
  "BUILD=0 SKIP_SETUP=1 FREEZE_HPA=1"
assert_contains "plan documents Helm rollback restore" "$OUT" "rollback"
assert_contains "plan states the decision rule" "$OUT" \
  "data must show a clear, repeatable improvement"
assert_contains "plan says no cluster calls were made" "$OUT" \
  "DRY_RUN=1 made no cluster, Helm, benchmark or network calls"

run_sweep explicit-dry env DRY_RUN=1 COMMAND_MARKER="$MARKER" PATH="$FAKE_BIN:$PATH" "$SWEEP"
if (( LAST_RC == 0 )); then
  pass "DRY_RUN=1 exits 0"
else
  failed "DRY_RUN=1 exits 0" "rc=$LAST_RC
$(cat "$LAST_ERR")"
fi
if [[ -e "$MARKER" ]]; then
  failed "DRY_RUN=1 never calls helm/kubectl" "$(cat "$MARKER")"
else
  pass "DRY_RUN=1 never calls helm/kubectl"
fi

# ---------------------------------------------------------------------------
# 2. Overrides
# ---------------------------------------------------------------------------
run_sweep overrides env DRY_RUN=1 RATE=1 DURATION=30s WARMUP=5s COOLDOWN=6s \
  SWEEP_VARIANTS="only:100m:200m:4:8:2" "$SWEEP"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  pass "variant and scenario overrides exit 0"
else
  failed "variant and scenario overrides exit 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "custom variant is printed" "$OUT" "only"
assert_contains "custom rate is printed" "$OUT" "rate=1/s/user"
assert_contains "custom windows are printed" "$OUT" "duration=30s warmup=5s cooldown=6s"
assert_contains "custom variant settings are printed" "$OUT" \
  "request=100m   limit=200m   consumer_workers=4   group_batch_size=8   group_fanout_lanes=2"
assert_not_contains "custom variant replaces the baseline matrix" "$OUT" "cpu2-wide"

run_sweep make-args "$SWEEP" DRY_RUN=1 SWEEP_VARIANTS="a:100m:200m:2:2:2"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  pass "Makefile-style KEY=VALUE arguments work"
else
  failed "Makefile-style KEY=VALUE arguments work" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "Makefile-style variant is printed" "$OUT" "a            request=100m"

# ---------------------------------------------------------------------------
# 3. Validation
# ---------------------------------------------------------------------------
run_sweep bad-dry-run env DRY_RUN=2 "$SWEEP"
assert_failure "DRY_RUN must be 0/1" "$LAST_RC" "$LAST_ERR" "DRY_RUN must be 0 or 1"

run_sweep bad-fields env DRY_RUN=1 SWEEP_VARIANTS="broken:1:2" "$SWEEP"
assert_failure "variant field count is validated" "$LAST_RC" "$LAST_ERR" \
  "must be name:request:limit:workers:batch:lanes"

run_sweep bad-request env DRY_RUN=1 SWEEP_VARIANTS="bad:abc:1:1:1:1" "$SWEEP"
assert_failure "invalid CPU quantity is rejected" "$LAST_RC" "$LAST_ERR" \
  "invalid CPU request"

run_sweep bad-limit env DRY_RUN=1 SWEEP_VARIANTS="bad:2:1:1:1:1" "$SWEEP"
assert_failure "CPU limit below request is rejected" "$LAST_RC" "$LAST_ERR" \
  "CPU limit (1) must be >= request (2)"

run_sweep bad-workers env DRY_RUN=1 SWEEP_VARIANTS="bad:1:2:0:1:1" "$SWEEP"
assert_failure "zero workers is rejected" "$LAST_RC" "$LAST_ERR" \
  "workers must be >= 1"

run_sweep duplicate env DRY_RUN=1 SWEEP_VARIANTS="a:1:2:1:1:1,a:1:2:1:1:1" "$SWEEP"
assert_failure "duplicate variant names are rejected" "$LAST_RC" "$LAST_ERR" \
  "duplicate variant name"

run_sweep bad-users env DRY_RUN=1 USERS=1 "$SWEEP"
assert_failure "users below 2 is rejected" "$LAST_RC" "$LAST_ERR" "USERS must be >= 2"

run_sweep bad-shards env DRY_RUN=1 USERS=2 SHARDS=3 "$SWEEP"
assert_failure "shards above users is rejected" "$LAST_RC" "$LAST_ERR" \
  "USERS (2) must be >= SHARDS (3)"

run_sweep unknown-arg "$SWEEP" DRY_RUN=1 --bogus
assert_failure "unknown argument is rejected" "$LAST_RC" "$LAST_ERR" \
  "unknown argument"

# ---------------------------------------------------------------------------
# 4. Execution path with stub Helm/kubectl and a stub benchmark (no cluster)
# ---------------------------------------------------------------------------
EXEC_BIN="$TMP_DIR/execbin"
EXEC_OUT="$TMP_DIR/exec-out"
EXEC_MARKER="$TMP_DIR/exec.marker"
mkdir -p "$EXEC_BIN" "$EXEC_OUT"
cat >"$EXEC_BIN/helm" <<'EOF'
#!/usr/bin/env bash
echo "helm $*" >>"${EXEC_MARKER:?}"
case "$*" in
  *" status "*) echo '{"version":7}' ;;
  *) exit 0 ;;
esac
EOF
cat >"$EXEC_BIN/kubectl" <<'EOF'
#!/usr/bin/env bash
echo "kubectl $*" >>"${EXEC_MARKER:?}"
case "$*" in
  *"get namespace"*) exit 0 ;;
  *"get deployment"*) printf 'nonoka-nonoka-im-msgworker' ;;
  *) exit 0 ;;
esac
EOF
cat >"$TMP_DIR/fake-bench.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
mkdir -p "$OUT_DIR/group-100"
cat >"$OUT_DIR/group-100/summary.json" <<'JSON'
{"scenario":"group-100","status":"pass","headline":{"latency_p50_ms":10,"latency_p95_ms":20,"latency_p99_ms":30,"sent":30,"expected_sends":30,"sent_deficit_pct":0},"kafka":{"im_group":{"after":{"lag":0,"state":"Stable"}}},"resources":{"status":"pass","components":{"msgworker":{"cpu_actual_pct_of_limit_max":50,"cpu_throttled_ratio_max":0.1,"cpu_actual_cores_sum":1,"cpu_limit_cores_sum":2,"memory_working_set_bytes_sum":1048576}}}}
JSON
EOF
chmod +x "$EXEC_BIN/helm" "$EXEC_BIN/kubectl" "$TMP_DIR/fake-bench.sh"

run_sweep exec env DRY_RUN=0 EXEC_MARKER="$EXEC_MARKER" PATH="$EXEC_BIN:$PATH" \
  OUT_DIR="$EXEC_OUT" BENCH_SCRIPT="$TMP_DIR/fake-bench.sh" \
  SWEEP_VARIANTS="a:1:2:2:2:2" "$SWEEP"
if (( LAST_RC == 0 )); then
  pass "DRY_RUN=0 executes the sweep with stub commands"
else
  failed "DRY_RUN=0 executes the sweep with stub commands" "rc=$LAST_RC
$(cat "$LAST_ERR")"
fi
assert_contains "execution upgrades the live msgworker resources" "$EXEC_MARKER" \
  "helm --kube-context kind-nonoka-ha -n nonoka upgrade nonoka"
assert_contains "execution sets the msgworker CPU limit" "$EXEC_MARKER" \
  "--set msgworker.resources.limits.cpu=2"
assert_contains "execution sets consumer_workers" "$EXEC_MARKER" \
  "--set config.msgworker.msgworker.consumer_workers=2"
assert_contains "execution waits for the msgworker rollout" "$EXEC_MARKER" \
  "kubectl --context kind-nonoka-ha -n nonoka rollout status deployment/nonoka-nonoka-im-msgworker"
assert_contains "execution rolls the release back on exit" "$EXEC_MARKER" \
  "helm --kube-context kind-nonoka-ha -n nonoka rollback nonoka 7"
assert_contains "execution writes sweep.csv" "$EXEC_OUT/sweep.csv" '"a","1","2",2,2,2'
assert_contains "execution writes summary.md" "$EXEC_OUT/summary.md" "P95 vs baseline"

# ---------------------------------------------------------------------------
# 5. Help
# ---------------------------------------------------------------------------
run_sweep help "$SWEEP" --help
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  pass "--help exits 0"
else
  failed "--help exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "--help prints usage" "$OUT" "Usage:"
assert_contains "--help documents DRY_RUN default" "$OUT" "DRY_RUN"
assert_contains "--help documents SWEEP_VARIANTS" "$OUT" "SWEEP_VARIANTS"
assert_contains "--help documents SKIP_SETUP dependency" "$OUT" "SKIP_SETUP=1"
assert_contains "--help documents the decision rule" "$OUT" "Decision rule"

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
