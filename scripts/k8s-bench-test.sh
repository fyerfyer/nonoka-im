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
assert_contains "default plan includes p2p-300" "$OUT" "p2p-300"
assert_contains "default plan includes group-100" "$OUT" "group-100"
assert_contains "default plan includes reconnect-storm" "$OUT" "reconnect-storm"
assert_contains "default plan includes agent-32" "$OUT" "agent-32"
assert_not_contains "default plan excludes opt-in group-1000" "$OUT" "group-1000"
assert_not_contains "default plan excludes opt-in ack-50k" "$OUT" "ack-50k"
assert_matches "default OUT_DIR uses test/loadtest/reports/k8s-bench-<timestamp>" "$OUT" \
  'test/loadtest/reports/k8s-bench-[0-9]{8}-[0-9]{6}'

# ---------------------------------------------------------------------------
# 3. Scenario selection and parsing
# ---------------------------------------------------------------------------
run_bench p2p env DRY_RUN=1 SCENARIOS=p2p-300 "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "SCENARIOS=p2p-300 dry run exits 0" "$OUT" "$ERR"
else
  failed "SCENARIOS=p2p-300 dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "SCENARIOS=p2p-300 includes p2p-300" "$OUT" "p2p-300"
assert_not_contains "SCENARIOS=p2p-300 excludes smoke" "$OUT" "smoke"

run_bench spaced env DRY_RUN=1 SCENARIOS='smoke, p2p-300' "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "SCENARIOS accepts spaces around commas" "$OUT" "$ERR"
else
  failed "SCENARIOS accepts spaces around commas" "rc=$LAST_RC
$(cat "$ERR")"
fi
assert_contains "spaced list includes smoke" "$OUT" "smoke"
assert_contains "spaced list includes p2p-300" "$OUT" "p2p-300"

run_bench all env DRY_RUN=1 SCENARIOS=all "$BENCH"
OUT="$LAST_OUT"
ERR="$LAST_ERR"
if (( LAST_RC == 0 )); then
  assert_success "SCENARIOS=all dry run exits 0" "$OUT" "$ERR"
else
  failed "SCENARIOS=all dry run exits 0" "rc=$LAST_RC
$(cat "$ERR")"
fi
# Group mode must explicitly pass the WebSocket endpoint; -base-url only covers
# HTTP login/setup, and the raw client otherwise defaults to localhost:8000.
if awk '/^run_group_scenario\(\)/,/^}/' "$BENCH" | grep -F -- '-gateways "$WS_URL"' >/dev/null; then
  pass "group scenario passes -gateways"
else
  failed "group scenario passes -gateways"
fi

for scenario in smoke p2p-300 group-100 group-1000 ack-50k reconnect-storm agent-32; do
  assert_contains "SCENARIOS=all includes $scenario" "$OUT" "$scenario"
done

run_bench optin env DRY_RUN=1 SCENARIOS=group-1000,ack-50k "$BENCH"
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

run_bench make-args "$BENCH" DRY_RUN=1 SCENARIOS=p2p-300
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
