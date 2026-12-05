#!/usr/bin/env bash
#
# k8s-plan-test.sh — self-test for scripts/k8s-plan.sh. No cluster required.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
PLAN="$ROOT/scripts/k8s-plan.sh"
PASS=0
FAIL=0

pass() { PASS=$((PASS + 1)); }
fail() { echo "FAIL: $*" >&2; FAIL=$((FAIL + 1)); }

run_ok() {
  local label=$1
  shift
  if "$@" >/dev/null 2>&1; then pass; else fail "$label (expected success)"; fi
}

run_fail() {
  local label=$1
  local pattern=$2
  shift 2
  local out
  if out=$("$@" 2>&1); then
    fail "$label (expected failure)"
    return
  fi
  if ! grep -Fq -- "$pattern" <<<"$out"; then
    fail "$label (missing '$pattern'; got: $(head -n1 <<<"$out"))"
    return
  fi
  pass
}

json_assert() {
  local label=$1
  local expr=$2
  shift 2
  local out
  out=$("$@" 2>/dev/null) || { fail "$label (command failed)"; return; }
  if jq -e "$expr" >/dev/null 2>&1 <<<"$out"; then
    pass
  else
    fail "$label (jq assertion failed: $expr; got $out)"
  fi
}

command -v jq >/dev/null 2>&1 || { echo "jq is required" >&2; exit 1; }

# Default full profile.
json_assert "default profile full" '.profile=="full" and .nodes==3 and .gateways==2 and .msgworkers==3 and .agents==2 and .bots==2' \
  env JSON=1 "$PLAN"
json_assert "default PDB value" '.pdb_max_unavailable==1' env JSON=1 "$PLAN"

# IM-only profile.
json_assert "im profile disables agent/bot" '.profile=="im" and .agents==0 and .bots==0' \
  env JSON=1 PROFILE=im AGENTS=0 BOTS=0 "$PLAN"

# HPA hint.
json_assert "hpa flag" '.hpa==1' env JSON=1 HPA=1 "$PLAN"

# Invalid combinations must fail with a useful message.
run_fail "single node DoNotSchedule" "at least 2 app-eligible nodes" \
  env NODES=1 "$PLAN"
run_fail "im profile with agent" "PROFILE=im requires AGENTS=0" \
  env PROFILE=im AGENTS=1 BOTS=0 "$PLAN"
run_fail "im-bot profile without bot" "PROFILE=im-bot requires BOTS >= 1" \
  env PROFILE=im-bot AGENTS=0 BOTS=0 "$PLAN"
run_fail "PDB larger than gateway" "GATEWAYS (1) must be greater than PDB" \
  env GATEWAYS=1 PDB=1 "$PLAN"
run_fail "zero gateway" "at least one gateway is required" \
  env GATEWAYS=0 "$PLAN"
run_fail "bad topology" "TOPOLOGY must be" \
  env TOPOLOGY=Random "$PLAN"

echo "k8s-plan tests: ${PASS} passed, ${FAIL} failed"
(( FAIL == 0 ))
