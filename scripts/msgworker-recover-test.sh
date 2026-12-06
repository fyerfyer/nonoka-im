#!/usr/bin/env bash
#
# msgworker-recover-test.sh — self-test for scripts/msgworker-recover.sh using
# a fake kubectl. No cluster required.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
RECOVER="$ROOT/scripts/msgworker-recover.sh"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/nonoka-recover-test.XXXXXX")"
trap 'rm -rf "$TMP"' EXIT

FAKE="$TMP/kubectl"
cat >"$FAKE" <<'FAKE_KUBECTL'
#!/usr/bin/env bash
set -euo pipefail

printf '%s\n' "$*" >>"${FAKE_KUBECTL_LOG:?}"
if [[ -n "${FAKE_AUTH_LOG:-}" ]]; then
  printf '%s\n' "$*" >>"$FAKE_AUTH_LOG"
fi

args=("$@")
i=0
while ((i < ${#args[@]})); do
  case "${args[i]}" in
    -n|--namespace) i=$((i + 2)) ;;
    --*) i=$((i + 1)) ;;
    *) break ;;
  esac
done
cmd="${args[i]:-}"
sub="${args[i + 1]:-}"

fake_metrics() {
  local calls_file="${FAKE_STATE:?}/calls"
  local calls=0
  if [[ -f "$calls_file" ]]; then
    calls=$(cat "$calls_file")
  fi
  calls=$((calls + 1))
  printf '%s\n' "$calls" >"$calls_file"

  local scenario="${FAKE_SCENARIO:-healthy}"
  local processed=0 lag=0 commit=0 commit_age=0 inflight=0 inflight_age=0 lag_age=5 retry=0 dlq=0
  case "$scenario" in
    healthy)
      processed=$((calls * 10))
      ;;
    fetch_stall)
      processed=50
      lag=42
      ;;
    commit_stall)
      processed=$((calls * 10))
      commit=3
      commit_age=600
      ;;
    inflight_stall)
      processed=$((calls * 10))
      inflight=2
      inflight_age=600
      ;;
    stale_lag)
      processed=50
      lag=42
      lag_age=600
      ;;
    transient_storm)
      processed=50
      lag=42
      retry=$((calls * 10))
      ;;
    dlq_fail)
      processed=50
      lag=42
      dlq=$((calls * 10))
      ;;
    counter_reset)
      # A pod replacement between samples lowers the summed process counter.
      if ((calls == 1)); then processed=100; else processed=50; fi
      lag=42
      ;;
    *)
      echo "unknown fake scenario: $scenario" >&2
      exit 2
      ;;
  esac

  cat <<EOF
# HELP nonoka_msgworker_kafka_lag fake
nonoka_msgworker_kafka_lag $lag
nonoka_msgworker_kafka_lag_last_success_age_seconds $lag_age
nonoka_msgworker_kafka_partition_lag{partition="0"} $lag
nonoka_msgworker_messages_processed_total $processed
nonoka_msgworker_commit_pending $commit
nonoka_msgworker_last_commit_age_seconds $commit_age
nonoka_msgworker_inflight_messages $inflight
nonoka_msgworker_oldest_inflight_age_seconds $inflight_age
nonoka_msgworker_kafka_transient_retry_total $retry
nonoka_msgworker_kafka_dlq_write_failures_total $dlq
EOF
}

case "$cmd" in
  get)
    case "$sub" in
      deploy)
        if [[ "$*" == *"last-recovery-at"* ]]; then
          printf '%s\n' "${FAKE_LAST_RECOVERY_AT:-0}"
        elif [[ "$*" == *"recovery-count"* ]]; then
          printf '%s\n' "${FAKE_RECOVERY_COUNT:-0}"
        else
          printf 'msgworker\n'
        fi
        ;;
      pods)
        if [[ "${FAKE_PODS_READY:-true}" == "true" ]]; then
          printf 'msgworker-abc true\n'
        else
          printf 'msgworker-abc false\n'
        fi
        ;;
      --raw)
        if [[ "${FAKE_PROXY_FAIL:-0}" == "1" ]]; then
          echo "error trying to reach service: network policy" >&2
          exit 1
        fi
        fake_metrics
        ;;
      *)
        echo "unexpected get subcommand: $sub" >&2
        exit 2
        ;;
    esac
    ;;
  exec)
    fake_metrics
    ;;
  annotate|rollout)
    ;;
  *)
    echo "unexpected kubectl command: $cmd" >&2
    exit 2
    ;;
esac
FAKE_KUBECTL
chmod +x "$FAKE"

PASS=0
FAIL=0
pass() { PASS=$((PASS + 1)); }
fail() { echo "FAIL: $*" >&2; FAIL=$((FAIL + 1)); }

LAST_OUTPUT=""
LAST_STATUS=0
CASE_STATE=""
CASE_LAST=0
CASE_COUNT=0
CASE_TOKEN=""
CASE_PODS_READY="true"
CASE_PROXY_FAIL=0

begin_case() {
  local name=$1
  CASE_STATE="$TMP/state-$name"
  rm -rf "$CASE_STATE"
  mkdir -p "$CASE_STATE"
  : >"$TMP/kubectl-$name.log"
  : >"$TMP/auth-$name.log"
  CASE_LAST=0
  CASE_COUNT=0
  CASE_TOKEN=""
  CASE_PODS_READY="true"
  CASE_PROXY_FAIL=0
  LAST_OUTPUT=""
  LAST_STATUS=0
  CASE_LOG="$TMP/kubectl-$name.log"
  CASE_AUTH="$TMP/auth-$name.log"
}

run_recover() {
  local scenario=$1
  shift
  local status=0
  LAST_OUTPUT=$(env \
    KUBECTL="$FAKE" \
    FAKE_STATE="$CASE_STATE" \
    FAKE_KUBECTL_LOG="$CASE_LOG" \
    FAKE_AUTH_LOG="$CASE_AUTH" \
    FAKE_SCENARIO="$scenario" \
    FAKE_LAST_RECOVERY_AT="$CASE_LAST" \
    FAKE_RECOVERY_COUNT="$CASE_COUNT" \
    FAKE_PODS_READY="$CASE_PODS_READY" \
    FAKE_PROXY_FAIL="$CASE_PROXY_FAIL" \
    METRICS_TOKEN="$CASE_TOKEN" \
    "$RECOVER" --samples 3 --interval 0 "$@" 2>&1) || status=$?
  LAST_STATUS=$status
}

assert_status() {
  local label=$1 want=$2
  if ((LAST_STATUS == want)); then
    pass
  else
    fail "$label: status=$LAST_STATUS want=$want; output: $LAST_OUTPUT"
  fi
}

assert_output() {
  local label=$1 pattern=$2
  if grep -Fq -- "$pattern" <<<"$LAST_OUTPUT"; then
    pass
  else
    fail "$label: output does not contain '$pattern'; output: $LAST_OUTPUT"
  fi
}

assert_log() {
  local label=$1 log=$2 pattern=$3
  if grep -Fq -- "$pattern" "$log"; then
    pass
  else
    fail "$label: log does not contain '$pattern'"
  fi
}

assert_no_log() {
  local label=$1 log=$2 pattern=$3
  if grep -Fq -- "$pattern" "$log"; then
    fail "$label: log unexpectedly contains '$pattern'"
  else
    pass
  fi
}

# Healthy samples must never restart.
begin_case healthy
run_recover healthy
assert_status "healthy status" 0
assert_output "healthy decision" "healthy:"
assert_no_log "healthy no restart" "$CASE_LOG" "rollout restart"

# A fetch stall is reported with the default dry-run and does not touch the
# Deployment.
begin_case fetch-dry-run
run_recover fetch_stall
assert_status "fetch stall dry-run status" 0
assert_output "fetch stall candidate" "fetch stall"
assert_output "fetch stall dry-run" "dry-run"
assert_no_log "fetch stall no annotate" "$CASE_LOG" "annotate"
assert_no_log "fetch stall no restart" "$CASE_LOG" "rollout restart"

# --execute annotates, restarts and waits for rollout status.
begin_case fetch-execute
run_recover fetch_stall --execute
assert_status "fetch stall execute status" 0
assert_output "fetch stall execute" "executing recovery"
assert_log "fetch execute annotate" "$CASE_LOG" "annotate"
assert_log "fetch execute restart" "$CASE_LOG" "rollout restart"
assert_log "fetch execute status" "$CASE_LOG" "rollout status"

# Commit and handler stalls are independent candidates.
begin_case commit-stall
run_recover commit_stall
assert_status "commit stall status" 0
assert_output "commit stall candidate" "commit stall"

begin_case handler-stall
run_recover inflight_stall
assert_status "handler stall status" 0
assert_output "handler stall candidate" "handler stall"

# Cooldown blocks a restart even when the stall is real.
begin_case cooldown
CASE_LAST=$(( $(date +%s) - 60 ))
CASE_COUNT=1
run_recover fetch_stall --execute
assert_status "cooldown status" 0
assert_output "cooldown skip" "cooldown active"
assert_no_log "cooldown no restart" "$CASE_LOG" "rollout restart"

# The 6h restart budget is separate from the 30m cooldown.
begin_case max-restarts
CASE_LAST=$(( $(date +%s) - 2000 ))
CASE_COUNT=3
run_recover fetch_stall --execute
assert_status "max restarts status" 0
assert_output "max restarts skip" "restart budget exhausted"
assert_no_log "max restarts no restart" "$CASE_LOG" "rollout restart"

# Stale lag data and growing retry/DLQ failure counters are safety skips.
begin_case stale-lag
run_recover stale_lag
assert_output "stale lag skip" "lag data is stale"

begin_case counter-reset
run_recover counter_reset
assert_output "counter reset skip" "processed counter reset during sampling"

begin_case transient-storm
run_recover transient_storm
assert_output "transient storm skip" "transient retry counter is increasing"

begin_case dlq-failures
run_recover dlq_fail
assert_output "dlq failures skip" "DLQ write failure counter is increasing"

# No ready pod means no recovery decision at all.
begin_case no-ready-pods
CASE_PODS_READY="false"
run_recover fetch_stall
assert_output "no ready pods skip" "no ready msgworker pods"
assert_no_log "no ready pods no restart" "$CASE_LOG" "rollout restart"

# When METRICS_TOKEN is set the script must use kubectl exec + wget with an
# Authorization header instead of the unauthenticated API proxy.
begin_case metrics-token
CASE_TOKEN="secret-token"
run_recover fetch_stall
assert_status "metrics token status" 0
assert_log "metrics token wget" "$CASE_AUTH" "wget"
assert_log "metrics token header" "$CASE_AUTH" "Authorization: Bearer secret-token"
assert_no_log "metrics token no proxy" "$CASE_LOG" "get --raw"

# NetworkPolicy may allow kubelet probes while blocking the apiserver -> pod
# proxy. The script must fall back to kubectl exec without losing the sample.
begin_case proxy-fallback
CASE_PROXY_FAIL=1
run_recover fetch_stall
assert_status "proxy fallback status" 0
assert_output "proxy fallback candidate" "fetch stall"
assert_log "proxy fallback exec" "$CASE_LOG" "exec"

# --audit-file receives the same decision line that goes to stdout.
begin_case audit-file
AUDIT="$TMP/audit.log"
run_recover fetch_stall --audit-file "$AUDIT"
assert_status "audit file status" 0
if [[ -s "$AUDIT" ]] && grep -Fq "fetch stall" "$AUDIT"; then
  pass
else
  fail "audit file missing fetch stall line"
fi

echo "msgworker-recover tests: ${PASS} passed, ${FAIL} failed"
((FAIL == 0))
