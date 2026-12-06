#!/usr/bin/env bash
#
# msgworker-recover.sh — detect a stalled msgworker Kafka consumer and restart
# the Deployment after bounded safety checks.
#
# Dry-run is the default. Pass --execute to annotate the Deployment and run
# `kubectl rollout restart`. The script restarts the whole Deployment only when
# every sampled replica agrees that consumption or committing is stalled. It
# never changes Kafka offsets, persistence, ordering or fan-out.
#
# Environment:
#   NAMESPACE=nonoka
#   MSGWORKER_SELECTOR=app.kubernetes.io/name=nonoka-im,app.kubernetes.io/component=msgworker
#   MSGWORKER_PROBE_PORT=18001
#   METRICS_TOKEN / OBSERVABILITY_METRICS_TOKEN
#   SAMPLES=3              metric samples per run
#   INTERVAL=30            seconds between samples
#   LAG_STALE_SECONDS=120  skip when broker lag data is older than this
#   COMMIT_STALE_SECONDS=300
#   INFLIGHT_STALE_SECONDS=300
#   COOLDOWN_SECONDS=1800
#   RESTART_WINDOW_SECONDS=21600
#   MAX_RESTARTS=3
#   ROLLOUT_TIMEOUT=300s
#   KUBECTL=kubectl
#
set -euo pipefail

NAMESPACE="${NAMESPACE:-nonoka}"
KUBECTL="${KUBECTL:-kubectl}"
SELECTOR="${MSGWORKER_SELECTOR:-app.kubernetes.io/name=nonoka-im,app.kubernetes.io/component=msgworker}"
PROBE_PORT="${MSGWORKER_PROBE_PORT:-18001}"
METRICS_TOKEN="${METRICS_TOKEN:-${OBSERVABILITY_METRICS_TOKEN:-}}"
SAMPLES="${SAMPLES:-3}"
INTERVAL="${INTERVAL:-30}"
LAG_STALE_SECONDS="${LAG_STALE_SECONDS:-120}"
COMMIT_STALE_SECONDS="${COMMIT_STALE_SECONDS:-300}"
INFLIGHT_STALE_SECONDS="${INFLIGHT_STALE_SECONDS:-300}"
COOLDOWN_SECONDS="${COOLDOWN_SECONDS:-1800}"
RESTART_WINDOW_SECONDS="${RESTART_WINDOW_SECONDS:-21600}"
MAX_RESTARTS="${MAX_RESTARTS:-3}"
ROLLOUT_TIMEOUT="${ROLLOUT_TIMEOUT:-300s}"

EXECUTE=0
AUDIT_FILE=""
TMP_DIR=""

usage() {
  cat <<'EOF'
Usage: msgworker-recover.sh [options]

  --execute                 restart the Deployment (default: dry-run)
  --dry-run                 report the decision without changing anything
  --namespace NAME          Kubernetes namespace (default: nonoka)
  --selector LABELS         msgworker label selector
  --samples N               metric samples to take (default: 3)
  --interval SECONDS        gap between samples (default: 30)
  --audit-file PATH         append audit lines to PATH
  --cooldown SECONDS        minimum gap between restarts (default: 1800)
  --max-restarts N          restart budget per window (default: 3)
  -h, --help                show this help

Safety skips: no ready pods, stale broker lag data, increasing transient retry
counter, increasing DLQ write failures, cooldown and restart budget.
EOF
}

cleanup() {
  if [[ -n "$TMP_DIR" && -d "$TMP_DIR" ]]; then
    rm -rf "$TMP_DIR"
  fi
}
trap cleanup EXIT

while (($#)); do
  case "$1" in
    --execute) EXECUTE=1 ;;
    --dry-run) EXECUTE=0 ;;
    --namespace) NAMESPACE="${2:?missing namespace}"; shift ;;
    --selector) SELECTOR="${2:?missing selector}"; shift ;;
    --samples) SAMPLES="${2:?missing sample count}"; shift ;;
    --interval) INTERVAL="${2:?missing interval}"; shift ;;
    --audit-file) AUDIT_FILE="${2:?missing audit file}"; shift ;;
    --cooldown) COOLDOWN_SECONDS="${2:?missing cooldown}"; shift ;;
    --max-restarts) MAX_RESTARTS="${2:?missing restart budget}"; shift ;;
    -h|--help) usage; exit 0 ;;
    *)
      echo "unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

is_uint() { [[ "${1:-}" =~ ^[0-9]+$ ]]; }
is_uint "$SAMPLES" || { echo "SAMPLES must be a non-negative integer" >&2; exit 2; }
is_uint "$INTERVAL" || { echo "INTERVAL must be a non-negative integer" >&2; exit 2; }
is_uint "$LAG_STALE_SECONDS" || { echo "LAG_STALE_SECONDS must be a non-negative integer" >&2; exit 2; }
is_uint "$COMMIT_STALE_SECONDS" || { echo "COMMIT_STALE_SECONDS must be a non-negative integer" >&2; exit 2; }
is_uint "$INFLIGHT_STALE_SECONDS" || { echo "INFLIGHT_STALE_SECONDS must be a non-negative integer" >&2; exit 2; }
is_uint "$COOLDOWN_SECONDS" || { echo "COOLDOWN_SECONDS must be a non-negative integer" >&2; exit 2; }
is_uint "$RESTART_WINDOW_SECONDS" || { echo "RESTART_WINDOW_SECONDS must be a non-negative integer" >&2; exit 2; }
is_uint "$MAX_RESTARTS" || { echo "MAX_RESTARTS must be a non-negative integer" >&2; exit 2; }
(( SAMPLES > 0 )) || { echo "SAMPLES must be at least 1" >&2; exit 2; }

if ! command -v "$KUBECTL" >/dev/null 2>&1; then
  echo "error: $KUBECTL not found in PATH" >&2
  exit 1
fi

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/nonoka-msgworker-recover.XXXXXX")"

audit() {
  local line
  line="$(date -u +%Y-%m-%dT%H:%M:%SZ) $*"
  printf '%s\n' "$line"
  if [[ -n "$AUDIT_FILE" ]]; then
    printf '%s\n' "$line" >>"$AUDIT_FILE"
  fi
}

skip() {
  audit "skip: $*"
  exit 0
}

mapfile -t deployments < <(
  "$KUBECTL" -n "$NAMESPACE" get deploy -l "$SELECTOR" \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null || true
)
if ((${#deployments[@]} == 0)); then
  skip "no msgworker deployment for selector $SELECTOR in namespace $NAMESPACE"
fi
if ((${#deployments[@]} > 1)); then
  skip "selector matched multiple deployments: ${deployments[*]}"
fi
DEPLOYMENT="${deployments[0]}"

mapfile -t ready_pods < <(
  "$KUBECTL" -n "$NAMESPACE" get pods -l "$SELECTOR" \
    -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.containerStatuses[0].ready}{"\n"}{end}' 2>/dev/null \
    | awk '$2 == "true" {print $1}'
)
if ((${#ready_pods[@]} == 0)); then
  skip "no ready msgworker pods for selector $SELECTOR"
fi

fetch_metrics_exec() {
  local pod=$1
  if [[ -n "$METRICS_TOKEN" ]]; then
    "$KUBECTL" -n "$NAMESPACE" exec "$pod" -- \
      wget -qO- --header="Authorization: Bearer ${METRICS_TOKEN}" \
      "http://127.0.0.1:${PROBE_PORT}/metrics"
  else
    "$KUBECTL" -n "$NAMESPACE" exec "$pod" -- \
      wget -qO- "http://127.0.0.1:${PROBE_PORT}/metrics"
  fi
}

fetch_metrics() {
  local pod=$1
  # A metrics token requires the authenticated exec path. Without a token,
  # prefer the API proxy and fall back to exec: a NetworkPolicy that allows
  # kubelet probes but not the apiserver -> pod proxy must not make the
  # recovery script blind.
  if [[ -n "$METRICS_TOKEN" ]]; then
    fetch_metrics_exec "$pod"
    return
  fi
  if "$KUBECTL" -n "$NAMESPACE" get --raw --request-timeout=5s \
    "/api/v1/namespaces/${NAMESPACE}/pods/${pod}:${PROBE_PORT}/proxy/metrics"; then
    return 0
  fi
  fetch_metrics_exec "$pod"
}

# Emit one line per sample: max_lag sum_processed max_commit pending_age
# max_inflight max_inflight_age max_lag_age sum_transient_retry sum_dlq_failures.
summarize_metrics() {
  awk '
    {
      name = $1
      sub(/\{.*/, "", name)
      value = $2 + 0
      if (name == "nonoka_msgworker_kafka_lag") {
        if (value > max_lag) max_lag = value
      } else if (name == "nonoka_msgworker_messages_processed_total") {
        processed += value
      } else if (name == "nonoka_msgworker_commit_pending") {
        if (value > max_commit) max_commit = value
      } else if (name == "nonoka_msgworker_last_commit_age_seconds") {
        if (value > max_commit_age) max_commit_age = value
      } else if (name == "nonoka_msgworker_inflight_messages") {
        if (value > max_inflight) max_inflight = value
      } else if (name == "nonoka_msgworker_oldest_inflight_age_seconds") {
        if (value > max_inflight_age) max_inflight_age = value
      } else if (name == "nonoka_msgworker_kafka_lag_last_success_age_seconds") {
        if (value > max_lag_age) max_lag_age = value
      } else if (name == "nonoka_msgworker_kafka_transient_retry_total") {
        transient_retry += value
      } else if (name == "nonoka_msgworker_kafka_dlq_write_failures_total") {
        dlq_failures += value
      }
    }
    END {
      printf "%d %d %d %d %d %d %d %d %d\n", max_lag, processed, max_commit, max_commit_age,
        max_inflight, max_inflight_age, max_lag_age, transient_retry, dlq_failures
    }
  ' "$1"
}

: >"$TMP_DIR/samples"
for ((sample = 1; sample <= SAMPLES; sample++)); do
  if ((sample > 1 && INTERVAL > 0)); then
    sleep "$INTERVAL"
  fi
  metrics_file="$TMP_DIR/sample-${sample}.metrics"
  : >"$metrics_file"
  fetched=0
  for pod in "${ready_pods[@]}"; do
    if output=$(fetch_metrics "$pod" 2>/dev/null); then
      printf '%s\n' "$output" >>"$metrics_file"
      fetched=$((fetched + 1))
    fi
  done
  if ((fetched == 0)); then
    skip "no metrics scraped from ready msgworker pods"
  fi
  summarize_metrics "$metrics_file" >>"$TMP_DIR/samples"
done

max_lag=0
first_processed=0
last_processed=0
max_commit=0
max_commit_age=0
max_inflight=0
max_inflight_age=0
max_lag_age=0
first_retry=0
last_retry=0
first_dlq_failures=0
last_dlq_failures=0
index=0
while read -r lag processed commit commit_age inflight inflight_age lag_age retry dlq_failures; do
  index=$((index + 1))
  ((lag > max_lag)) && max_lag=$lag
  ((commit > max_commit)) && max_commit=$commit
  ((commit_age > max_commit_age)) && max_commit_age=$commit_age
  ((inflight > max_inflight)) && max_inflight=$inflight
  ((inflight_age > max_inflight_age)) && max_inflight_age=$inflight_age
  ((lag_age > max_lag_age)) && max_lag_age=$lag_age
  if ((index == 1)); then
    first_processed=$processed
    first_retry=$retry
    first_dlq_failures=$dlq_failures
  fi
  last_processed=$processed
  last_retry=$retry
  last_dlq_failures=$dlq_failures
done <"$TMP_DIR/samples"

if ((max_lag_age > LAG_STALE_SECONDS)); then
  skip "broker lag data is stale (age=${max_lag_age}s > ${LAG_STALE_SECONDS}s)"
fi
# A pod restart or replacement during sampling lowers the summed counter; that
# is not a stall, and restarting the whole Deployment would make it worse.
if ((last_processed < first_processed)); then
  skip "processed counter reset during sampling (pod replacement); not a stall"
fi
if ((last_retry > first_retry)); then
  skip "transient retry counter is increasing; dependencies are recovering"
fi
if ((last_dlq_failures > first_dlq_failures)); then
  skip "DLQ write failure counter is increasing; fix the DLQ path first"
fi

candidate=""
if ((max_lag > 0 && last_processed <= first_processed)); then
  candidate="fetch stall: lag=${max_lag} processed=${first_processed}->${last_processed}"
elif ((max_commit > 0 && max_commit_age > COMMIT_STALE_SECONDS)); then
  candidate="commit stall: commit_pending=${max_commit} last_commit_age=${max_commit_age}s"
elif ((max_inflight > 0 && max_inflight_age > INFLIGHT_STALE_SECONDS)); then
  candidate="handler stall: inflight=${max_inflight} oldest_inflight_age=${max_inflight_age}s"
fi

if [[ -z "$candidate" ]]; then
  audit "healthy: lag=${max_lag} processed=${first_processed}->${last_processed} commit_pending=${max_commit} inflight=${max_inflight}"
  exit 0
fi

read_annotation() {
  "$KUBECTL" -n "$NAMESPACE" get deploy "$DEPLOYMENT" \
    -o jsonpath="{.metadata.annotations.nonoka\.im/$1}" 2>/dev/null || true
}

last_recovery_at="$(read_annotation last-recovery-at)"
recovery_count="$(read_annotation recovery-count)"
last_recovery_at="${last_recovery_at:-0}"
recovery_count="${recovery_count:-0}"
if ! is_uint "$last_recovery_at"; then
  if parsed=$(date -u -d "$last_recovery_at" +%s 2>/dev/null); then
    last_recovery_at=$parsed
  else
    last_recovery_at=0
  fi
fi
is_uint "$recovery_count" || recovery_count=0

now=$(date +%s)
if ((last_recovery_at > 0 && now - last_recovery_at >= RESTART_WINDOW_SECONDS)); then
  recovery_count=0
fi
if ((recovery_count >= MAX_RESTARTS && last_recovery_at > 0 && now - last_recovery_at < RESTART_WINDOW_SECONDS)); then
  skip "restart budget exhausted (${recovery_count}/${MAX_RESTARTS} within ${RESTART_WINDOW_SECONDS}s)"
fi
if ((last_recovery_at > 0 && now - last_recovery_at < COOLDOWN_SECONDS)); then
  skip "cooldown active (last recovery $((now - last_recovery_at))s ago < ${COOLDOWN_SECONDS}s)"
fi

next_count=$((recovery_count + 1))
audit "candidate ${DEPLOYMENT}: ${candidate}"

if ((EXECUTE == 0)); then
  audit "dry-run: would annotate nonoka.im/last-recovery-at=${now} nonoka.im/recovery-count=${next_count} and run kubectl rollout restart deploy/${DEPLOYMENT}"
  exit 0
fi

audit "executing recovery ${next_count}/${MAX_RESTARTS}: deployment/${DEPLOYMENT} namespace=${NAMESPACE}"
"$KUBECTL" -n "$NAMESPACE" annotate deploy "$DEPLOYMENT" --overwrite \
  "nonoka.im/last-recovery-at=${now}" "nonoka.im/recovery-count=${next_count}"
"$KUBECTL" -n "$NAMESPACE" rollout restart deploy "$DEPLOYMENT"
"$KUBECTL" -n "$NAMESPACE" rollout status deploy "$DEPLOYMENT" --timeout="$ROLLOUT_TIMEOUT"
audit "recovery complete: deployment/${DEPLOYMENT} restarted"
