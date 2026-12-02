#!/usr/bin/env bash
#
# agent-replica-matrix.sh — run cmd/agent-load against the scale stack while
# varying the number of agent-worker replicas. The matrix is intentionally
# small and reproducible: one Kafka partition count, several replica counts,
# and the fake Agent runtime so no model is called.
#
# Port assumptions (see deploy/compose/scale.yml):
#   - nginx HTTP API:        http://127.0.0.1:18000
#   - gateway-1 WebSocket:   ws://127.0.0.1:8001/ws
#   - gateway-2 WebSocket:   ws://127.0.0.1:8002/ws
# All are overridable (BASE_URL, GATEWAYS).
#
# Environment:
#   REPLICAS=2 4 8              agent-worker replica counts
#   PARTITIONS=64              Kafka agent-events partition counts (e.g. "64 128")
#   USERS=32                   load users
#   RATE=0.5                   messages/second/user
#   DURATION=30s               measured window
#   WARMUP=5s                  warmup window
#   COOLDOWN=5s                post-window drain
#   HOT_AGENTS=0               0 = one agent per user (matrix default, avoids
#                              the default shared-agent run quota); 1 = one
#                              shared agent for all users
#   AGENTS=0                   explicit total agent count (overrides HOT_AGENTS)
#   AGENT_FAKE_RUNTIME_DELAY=150ms
#   BASE_URL=http://127.0.0.1:18000
#   GATEWAYS=ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws
#   MSG_WORKERS=3
#   AGENT_EVENTS_GROUP=nonoka-agent-worker
#   SETUP_CONCURRENCY=4
#   LAG_WAIT_TIMEOUT=180       seconds to wait for consumer lag 0
#   QUEUE_DRAIN_TIMEOUT=300    seconds to wait for agent_runs to drain
#   REQUIRE_LAG_ZERO=1         fail instead of warning on lag timeout
#   SETTLE_SECS=2              settle time after scaling workers
#   OUT_DIR=test/loadtest/reports/agent-matrix-<timestamp>
#   KEEP=1                     leave the scale stack running
#   REUSE_STACK=1              use an already-running scale stack
#   BUILD=0                    skip the initial image build
#
# Requires: docker + docker compose, go, curl. python3 is used for summary.md
# when available.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT/docker-compose.scale.yml"
COMPOSE=(docker compose -f "$COMPOSE_FILE")

REPLICAS="${REPLICAS:-2 4 8}"
PARTITIONS="${PARTITIONS:-64}"
USERS="${USERS:-32}"
RATE="${RATE:-0.5}"
DURATION="${DURATION:-30s}"
WARMUP="${WARMUP:-5s}"
COOLDOWN="${COOLDOWN:-5s}"
HOT_AGENTS="${HOT_AGENTS:-0}"
AGENTS="${AGENTS:-0}"
PASSWORD="${PASSWORD:-pass123456}"
AGENT_FAKE_RUNTIME_DELAY="${AGENT_FAKE_RUNTIME_DELAY:-150ms}"
BASE_URL="${BASE_URL:-http://127.0.0.1:18000}"
GATEWAYS="${GATEWAYS:-ws://127.0.0.1:8001/ws,ws://127.0.0.1:8002/ws}"
MSG_WORKERS="${MSG_WORKERS:-3}"
AGENT_EVENTS_GROUP="${AGENT_EVENTS_GROUP:-nonoka-agent-worker}"
SETUP_CONCURRENCY="${SETUP_CONCURRENCY:-4}"
LAG_WAIT_TIMEOUT="${LAG_WAIT_TIMEOUT:-180}"
QUEUE_DRAIN_TIMEOUT="${QUEUE_DRAIN_TIMEOUT:-300}"
REQUIRE_LAG_ZERO="${REQUIRE_LAG_ZERO:-1}"
SETTLE_SECS="${SETTLE_SECS:-2}"
BIN_DIR="$(mktemp -d "${TMPDIR:-/tmp}/nonoka-agent-load.XXXXXX")"
BIN="$BIN_DIR/agent-load"
OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/agent-matrix-$(date +%Y%m%d-%H%M%S)}"
KEEP="${KEEP:-0}"
REUSE_STACK="${REUSE_STACK:-0}"
BUILD="${BUILD:-1}"
STARTED_STACK=0

info() { echo "==> $*"; }
fail() { echo "ERROR: $*" >&2; exit 1; }

cleanup() {
  local status=$?
  rm -rf "$BIN_DIR"
  if [[ "$STARTED_STACK" == "1" && "$KEEP" != "1" ]]; then
    info "stopping scale stack (set KEEP=1 to keep it)"
    "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

validate_inputs() {
  command -v docker >/dev/null 2>&1 || fail "docker is not installed"
  docker info >/dev/null 2>&1 || fail "docker daemon is not reachable"
  command -v curl >/dev/null 2>&1 || fail "curl is not installed"
  command -v go >/dev/null 2>&1 || fail "go is not installed"
  read -r -a partition_list <<< "$PARTITIONS"
  [[ "${#partition_list[@]}" -gt 0 ]] || fail "PARTITIONS must list at least one count"
  local p
  for p in "${partition_list[@]}"; do
    [[ "$p" =~ ^[1-9][0-9]*$ ]] || fail "PARTITIONS contains a non-positive count: '$p'"
  done
  [[ "$USERS" =~ ^[1-9][0-9]*$ ]] || fail "USERS must be a positive integer (got '$USERS')"
  read -r -a replica_list <<< "$REPLICAS"
  [[ "${#replica_list[@]}" -gt 0 ]] || fail "REPLICAS must list at least one count"
  local n
  for n in "${replica_list[@]}"; do
    [[ "$n" =~ ^[1-9][0-9]*$ ]] || fail "REPLICAS contains a non-positive count: '$n'"
    for p in "${partition_list[@]}"; do
      if (( n > p )); then
        echo "warning: replicas=$n exceeds partitions=$p; extra workers will sit idle" >&2
      fi
    done
  done
}

build_generator() {
  info "building cmd/agent-load"
  (cd "$ROOT" && go build -o "$BIN" ./cmd/agent-load)
}

scale_agent_workers() {
  local replicas="$1" partitions="$2" first="$3"
  export AGENT_FAKE_RUNTIME=1
  export AGENT_FAKE_RUNTIME_DELAY
  export KAFKA_AGENT_EVENT_PARTITIONS="$partitions"
  export AGENT_WORKER_REPLICAS="$replicas"
  export MSG_WORKERS
  export AGENT_EVENTS_GROUP

  if [[ "$first" == "1" ]]; then
    local build_args=(--build)
    if [[ "$REUSE_STACK" == "1" || "$BUILD" != "1" ]]; then
      build_args=(--no-build)
    fi
    info "starting scale stack: replicas=$replicas partitions=$partitions fake_delay=$AGENT_FAKE_RUNTIME_DELAY"
    "${COMPOSE[@]}" up -d "${build_args[@]}" \
      --scale msgworker="$MSG_WORKERS" \
      --scale agent-worker="$replicas"
  else
    info "scaling agent-worker to $replicas"
    "${COMPOSE[@]}" up -d --no-build --no-deps \
      --scale agent-worker="$replicas" agent-worker
  fi
}

wait_for_service() {
  local service="$1" want="$2" timeout="${3:-240}"
  local deadline=$((SECONDS + timeout))
  while (( SECONDS < deadline )); do
    mapfile -t ids < <("${COMPOSE[@]}" ps -q "$service" 2>/dev/null || true)
    if (( ${#ids[@]} >= want )); then
      local ready=1 id status
      for id in "${ids[@]}"; do
        status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$id" 2>/dev/null || echo missing)"
        if [[ "$status" != "healthy" && "$status" != "running" ]]; then
          ready=0
          break
        fi
      done
      if (( ready == 1 )); then
        return 0
      fi
    fi
    sleep 2
  done
  "${COMPOSE[@]}" ps "$service" || true
  fail "$service replicas did not become ready ($want wanted)"
}

wait_for_agent_workers() {
  wait_for_service agent-worker "$1" 240
}

wait_for_backend() {
  local deadline=$((SECONDS + 180))
  while (( SECONDS < deadline )); do
    if curl -fsS --max-time 3 "$BASE_URL/nginx-health" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  fail "backend $BASE_URL is not reachable"
}

kafka_group_lag() {
  local output
  output="$("${COMPOSE[@]}" exec -T kafka kafka-consumer-groups \
    --bootstrap-server kafka:19092 --describe --group "$AGENT_EVENTS_GROUP" 2>/dev/null || true)"
  # Columns: GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...
  # A missing group (before any traffic) has no numeric rows and is treated as 0.
  awk 'NR > 1 && $6 ~ /^-?[0-9]+$/ { sum += $6 } END { printf "%d", sum + 0 }' <<<"$output"
}

agent_queue_depth() {
  "${COMPOSE[@]}" exec -T postgres psql -U nonoka -d nonoka -tAc \
    "SELECT count(*) FROM agent_runs WHERE status IN ('queued','running','waiting_approval')" \
    2>/dev/null | tr -d '[:space:]'
}

wait_for_agent_queue_idle() {
  local deadline=$((SECONDS + QUEUE_DRAIN_TIMEOUT)) depth=""
  while (( SECONDS < deadline )); do
    depth="$(agent_queue_depth)"
    if [[ "$depth" == "0" ]]; then
      return 0
    fi
    sleep 2
  done
  echo "warning: agent queue still has '$depth' active runs after ${QUEUE_DRAIN_TIMEOUT}s" >&2
}

wait_for_lag_zero() {
  local deadline=$((SECONDS + LAG_WAIT_TIMEOUT)) lag=""
  while (( SECONDS < deadline )); do
    lag="$(kafka_group_lag)"
    if [[ "$lag" == "0" ]]; then
      return 0
    fi
    sleep 2
  done
  if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
    fail "Kafka consumer lag for $AGENT_EVENTS_GROUP is $lag after ${LAG_WAIT_TIMEOUT}s"
  fi
  echo "warning: Kafka consumer lag is $lag after ${LAG_WAIT_TIMEOUT}s; continuing" >&2
}

run_generator() {
  local replicas="$1" partitions="$2" prefix="$3"
  local state="$BIN_DIR/state-$partitions.json"
  info "running load: replicas=$replicas partitions=$partitions users=$USERS rate=$RATE duration=$DURATION hot_agents=$HOT_AGENTS"
  if ! "$BIN" \
    -base-url "$BASE_URL" \
    -gateways "$GATEWAYS" \
    -users "$USERS" \
    -agents "$AGENTS" \
    -hot-agents "$HOT_AGENTS" \
    -rate "$RATE" \
    -duration "$DURATION" \
    -warmup "$WARMUP" \
    -cooldown "$COOLDOWN" \
    -password "$PASSWORD" \
    -setup-concurrency "$SETUP_CONCURRENCY" \
    -state-file "$state" \
    -out "$prefix.json" \
    >"$prefix.log" 2>&1; then
    fail "agent-load failed for replicas=$replicas; inspect $prefix.log"
  fi
}

scrape_worker_metrics() {
  local prefix="$1"
  mapfile -t ids < <("${COMPOSE[@]}" ps -q agent-worker 2>/dev/null || true)
  if (( ${#ids[@]} == 0 )); then
    echo "no agent-worker containers found" >"$prefix-metrics.txt"
    return 0
  fi
  local id name ip out
  for id in "${ids[@]}"; do
    name="$(docker inspect -f '{{.Name}}' "$id" 2>/dev/null | sed 's#^/##')"
    [[ -n "$name" ]] || name="$id"
    out="$prefix-metrics-$name.txt"
    if docker exec "$id" wget -qO- http://127.0.0.1:8091/metrics >"$out" 2>/dev/null && [[ -s "$out" ]]; then
      continue
    fi
    ip="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$id" 2>/dev/null || true)"
    if [[ -n "$ip" ]] && curl -fsS --max-time 5 "http://$ip:8091/metrics" >"$out" 2>/dev/null; then
      continue
    fi
    echo "metrics endpoint unreachable for $name" >"$out"
  done
}

capture_consumer_group() {
  local prefix="$1"
  "${COMPOSE[@]}" exec -T kafka kafka-consumer-groups \
    --bootstrap-server kafka:19092 --describe --group "$AGENT_EVENTS_GROUP" \
    >"$prefix-consumer-group.txt" 2>&1 || true
}

write_environment() {
  cat >"$OUT_DIR/environment.txt" <<EOF
compose_file=$COMPOSE_FILE
replicas=$REPLICAS
partitions=$PARTITIONS
users=$USERS
rate=$RATE
duration=$DURATION
warmup=$WARMUP
cooldown=$COOLDOWN
hot_agents=$HOT_AGENTS
agents=$AGENTS
fake_runtime=1
fake_runtime_delay=$AGENT_FAKE_RUNTIME_DELAY
base_url=$BASE_URL
gateways=$GATEWAYS
agent_events_group=$AGENT_EVENTS_GROUP
started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
EOF
}

write_summary() {
  local summary="$OUT_DIR/summary.md"
  cat >"$summary" <<EOF
# Agent replica matrix — $(date -u +%Y-%m-%dT%H:%M:%SZ)

- Stack: \`docker compose -f docker-compose.scale.yml\` (project \`nonoka-im-scale\`)
- Agent runtime: fake (no model call), delay \`$AGENT_FAKE_RUNTIME_DELAY\`
- Kafka \`agent-events\` partitions: \`$PARTITIONS\`
- Users/rate/window: \`$USERS\` users @ \`$RATE\` msg/s/user, \`$DURATION\` measured,
  \`$WARMUP\` warmup, \`$COOLDOWN\` cooldown
- Agent topology: \`-hot-agents $HOT_AGENTS -agents $AGENTS\`
- Gateways: \`$GATEWAYS\`
- Base URL: \`$BASE_URL\`

> **These are local lab numbers, not a production SLA.** The fake runtime,
> Docker Desktop/CE networking, a shared host CPU, and a single load-generator
> process all affect the result. Compare rows from the same run only.

## Results

EOF

  if command -v python3 >/dev/null 2>&1; then
    python3 - "$OUT_DIR" >>"$summary" <<'PY'
import glob
import json
import os
import re
import sys

out = sys.argv[1]
rows = []
for path in glob.glob(os.path.join(out, "replicas-*-partitions-*.json")):
    match = re.search(r"replicas-(\d+)-partitions-(\d+)\.json$", path)
    if not match:
        continue
    with open(path, encoding="utf-8") as handle:
        report = json.load(handle)
    rows.append((
        int(match.group(2)),
        int(match.group(1)),
        report,
    ))

if not rows:
    print("_No JSON reports found._")
    raise SystemExit(1)

print("| replicas | partitions | offered/s | sent | completed | failed | cancelled | send errors | timed out | pending | throughput/s | send p50/p95 ms | e2e p50/p95/p99 ms |")
print("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
for partitions, replicas, report in sorted(rows):
    lat = report.get("latency_ms", {})
    send = report.get("send_latency_ms", {})
    offered = float(report.get("users", 0)) * float(report.get("rate", 0))
    print(
        f"| {replicas} | {partitions} | {offered:.1f} | {report.get('sent', 0)} | "
        f"{report.get('runs_completed', 0)} | {report.get('runs_failed', 0)} | "
        f"{report.get('runs_cancelled', 0)} | {report.get('send_errors', 0)} | "
        f"{report.get('timed_out', 0)} | {report.get('pending_at_end', 0)} | "
        f"{report.get('throughput_per_sec', 0):.2f} | "
        f"{send.get('p50', 0):.1f}/{send.get('p95', 0):.1f} | "
        f"{lat.get('p50', 0):.1f}/{lat.get('p95', 0):.1f}/{lat.get('p99', 0):.1f} |"
    )

print()
print("Metrics and consumer-group dumps are stored next to each JSON report:")
print()
for partitions, replicas, _ in sorted(rows):
    print(f"- \`replicas-{replicas}-partitions-{partitions}.log\`")
    print(f"- \`replicas-{replicas}-partitions-{partitions}-metrics-*.txt\` (raw \`/metrics\` per worker)")
    print(f"- \`replicas-{replicas}-partitions-{partitions}-consumer-group.txt\`")
PY
  else
    echo "_python3 is not installed; see the per-combo JSON files instead._" >>"$summary"
  fi
}

validate_inputs
build_generator
mkdir -p "$OUT_DIR"
write_environment

if [[ "$REUSE_STACK" == "1" ]]; then
  info "REUSE_STACK=1: using the running scale stack"
else
  if [[ -n "$("${COMPOSE[@]}" ps -q 2>/dev/null)" ]]; then
    fail "the scale stack is already running; run 'make demo-scale-down' first or set REUSE_STACK=1"
  fi
  STARTED_STACK=1
fi

first=1
for partitions in $PARTITIONS; do
  for replicas in $REPLICAS; do
    prefix="$OUT_DIR/replicas-$replicas-partitions-$partitions"
    scale_agent_workers "$replicas" "$partitions" "$first"
    first=0
    wait_for_agent_workers "$replicas"
    wait_for_service msgworker 1 240
    wait_for_backend
    if (( SETTLE_SECS > 0 )); then
      sleep "$SETTLE_SECS"
    fi
    wait_for_lag_zero
    run_generator "$replicas" "$partitions" "$prefix"
    scrape_worker_metrics "$prefix"
    capture_consumer_group "$prefix"
    info "combo done: replicas=$replicas partitions=$partitions -> $prefix.json"
  done
done

write_summary
info "reports: $OUT_DIR"
info "summary: $OUT_DIR/summary.md"
if [[ "$KEEP" == "1" ]]; then
  info "KEEP=1: scale stack left running"
fi
