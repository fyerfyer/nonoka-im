#!/usr/bin/env bash
#
# agent-replica-matrix.sh — run cmd/agent-load against the scale stack while
# varying the number of agent-worker replicas. The matrix is intentionally
# small and reproducible: one Kafka partition count, several replica counts,
# and the fake Agent runtime so no model is called.
#
# Every combination is isolated:
#   1. scale workers and let the stack settle;
#   2. wait for consumer lag 0 and for agent_runs to drain (pre-window gate);
#   3. scrape worker metrics + queue stats before the generator;
#   4. run the generator;
#   5. wait for lag 0 and for agent_runs to drain again (post-window gate);
#   6. scrape worker metrics + queue stats after the generator and write deltas.
# Counters are cumulative per process, so only the before/after delta belongs
# to a combination. The raw after scrape is kept for debugging, never used as
# that combination's throughput.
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
#   KAFKA_CONTAINER=            override Kafka container discovery
#   KAFKA_BOOTSTRAP=            override Kafka CLI bootstrap
#                               (default kafka:19092, then localhost:19092)
#   SETUP_CONCURRENCY=4
#   LAG_WAIT_TIMEOUT=180       seconds to wait for consumer lag 0
#   QUEUE_DRAIN_TIMEOUT=300    seconds to wait for agent_runs to drain
#   REQUIRE_LAG_ZERO=1         fail instead of warning on lag timeout
#   REQUIRE_QUEUE_IDLE=1       fail instead of warning when active runs remain
#   SETTLE_SECS=2              settle time after scaling workers
#   OUT_DIR=test/loadtest/reports/agent-matrix-<timestamp>
#   KEEP=1                     leave the scale stack running
#   REUSE_STACK=1              use an already-running scale stack
#   BUILD=0                    skip the initial image build
#
# Requires: docker + docker compose, go, curl. python3 is used for summary.md
# and per-combo metrics deltas when available.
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
KAFKA_CONTAINER="${KAFKA_CONTAINER:-}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-}"
# 8 agent workers need 520 direct PostgreSQL connections; the scale default
# of 500 would make that row stall on connection acquisition.
POSTGRES_MAX_CONNECTIONS="${POSTGRES_MAX_CONNECTIONS:-800}"
export POSTGRES_MAX_CONNECTIONS
SETUP_CONCURRENCY="${SETUP_CONCURRENCY:-4}"
LAG_WAIT_TIMEOUT="${LAG_WAIT_TIMEOUT:-180}"
QUEUE_DRAIN_TIMEOUT="${QUEUE_DRAIN_TIMEOUT:-300}"
REQUIRE_LAG_ZERO="${REQUIRE_LAG_ZERO:-1}"
REQUIRE_QUEUE_IDLE="${REQUIRE_QUEUE_IDLE:-1}"
SETTLE_SECS="${SETTLE_SECS:-2}"
BIN_DIR="$(mktemp -d "${TMPDIR:-/tmp}/nonoka-agent-load.XXXXXX")"
BIN="$BIN_DIR/agent-load"
OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/agent-matrix-$(date +%Y%m%d-%H%M%S)}"
KEEP="${KEEP:-0}"
REUSE_STACK="${REUSE_STACK:-0}"
BUILD="${BUILD:-1}"
STARTED_STACK=0
KAFKA_CONTAINER_OK=""
KAFKA_CLI_OK=""
KAFKA_BOOTSTRAP_OK=""

info() { echo "==> $*"; }
warn() { echo "WARNING: $*" >&2; }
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
  [[ "$LAG_WAIT_TIMEOUT" =~ ^[0-9]+$ ]] || fail "LAG_WAIT_TIMEOUT must be an integer"
  [[ "$QUEUE_DRAIN_TIMEOUT" =~ ^[0-9]+$ ]] || fail "QUEUE_DRAIN_TIMEOUT must be an integer"
  [[ "$SETTLE_SECS" =~ ^[0-9]+$ ]] || fail "SETTLE_SECS must be an integer"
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
  # Direct pools at 8 agent workers are 520 connections: 2 gateways x 50 +
  # 3 msgworkers x 50 + 8 agent workers x 30 + bot-worker x 30. The default
  # scale Postgres max_connections=500 would make the 8-replica row fail for
  # reasons unrelated to agent scaling. Keep the matrix rows comparable.
  export POSTGRES_MAX_CONNECTIONS="${POSTGRES_MAX_CONNECTIONS:-800}"

  if [[ "$first" == "1" ]]; then
    local build_args=(--build)
    if [[ "$REUSE_STACK" == "1" || "$BUILD" != "1" ]]; then
      build_args=(--no-build)
    fi
    info "starting scale stack: replicas=$replicas partitions=$partitions fake_delay=$AGENT_FAKE_RUNTIME_DELAY"
    "${COMPOSE[@]}" up -d "${build_args[@]}" \
      --scale msgworker="$MSG_WORKERS" \
      --scale agent-worker="$replicas"
    # Even when the stack was reused, start every agent-worker fresh so its
    # per-process counters are zero at the pre-window scrape.
    "${COMPOSE[@]}" up -d --no-build --no-deps --force-recreate \
      --scale agent-worker="$replicas" agent-worker
  else
    info "scaling agent-worker to $replicas (force-recreate for clean per-process deltas)"
    "${COMPOSE[@]}" up -d --no-build --no-deps --force-recreate \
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

discover_kafka_container() {
  if [[ -n "$KAFKA_CONTAINER" ]]; then
    printf '%s\n' "$KAFKA_CONTAINER"
    return 0
  fi
  local -a ids=()
  mapfile -t ids < <("${COMPOSE[@]}" ps -q kafka 2>/dev/null || true)
  if (( ${#ids[@]} > 0 )); then
    docker inspect -f '{{.Name}}' "${ids[0]}" 2>/dev/null | sed 's#^/##' || true
    return 0
  fi
  docker ps --format '{{.Names}}' 2>/dev/null | awk 'tolower($0) ~ /kafka/ { print; exit }' || true
}

# Prints the consumer-group description on success, returns 2 when the group
# does not exist yet (no traffic), and 1 when no Kafka CLI/bootstrap worked.
kafka_describe_group() {
  local container bootstrap cmd out rc last_err=""
  container="$(discover_kafka_container)"
  if [[ -z "$container" ]]; then
    printf 'no Kafka container found; set KAFKA_CONTAINER\n' >&2
    return 1
  fi

  local -a bootstraps=()
  if [[ -n "$KAFKA_BOOTSTRAP" ]]; then
    bootstraps=("$KAFKA_BOOTSTRAP")
  else
    bootstraps=("kafka:19092" "localhost:19092")
  fi
  local -a commands=(kafka-consumer-groups kafka-consumer-groups.sh /opt/kafka/bin/kafka-consumer-groups.sh)

  if [[ -n "$KAFKA_CLI_OK" && -n "$KAFKA_BOOTSTRAP_OK" ]]; then
    rc=0
    out="$(docker exec "$container" "$KAFKA_CLI_OK" \
      --bootstrap-server "$KAFKA_BOOTSTRAP_OK" --describe --group "$AGENT_EVENTS_GROUP" 2>&1)" || rc=$?
    if grep -Eqi 'does not exist|group not found' <<<"$out"; then
      return 2
    fi
    if (( rc == 0 )); then
      printf '%s\n' "$out"
      return 0
    fi
    last_err="$out"
    KAFKA_CLI_OK=""
    KAFKA_BOOTSTRAP_OK=""
  fi

  for bootstrap in "${bootstraps[@]}"; do
    for cmd in "${commands[@]}"; do
      rc=0
      out="$(docker exec "$container" "$cmd" \
        --bootstrap-server "$bootstrap" --describe --group "$AGENT_EVENTS_GROUP" 2>&1)" || rc=$?
      if grep -Eqi 'does not exist|group not found' <<<"$out"; then
        return 2
      fi
      if (( rc == 0 )); then
        KAFKA_CONTAINER_OK="$container"
        KAFKA_CLI_OK="$cmd"
        KAFKA_BOOTSTRAP_OK="$bootstrap"
        printf '%s\n' "$out"
        return 0
      fi
      last_err="$out"
    done
  done

  printf '%s\n' "${last_err:-no kafka-consumer-groups CLI worked in container $container}" >&2
  printf 'tried container=%s bootstraps=%s commands=%s\n' \
    "$container" "${bootstraps[*]}" "${commands[*]}" >&2
  return 1
}

kafka_group_lag() {
  local out rc lag
  rc=0
  out="$(kafka_describe_group)" || rc=$?
  if (( rc == 2 )); then
    # A group that has never committed is empty, not unknown.
    printf '0'
    return 0
  fi
  if (( rc != 0 )); then
    return 1
  fi
  if ! lag="$(awk '
    $1 == "GROUP" && $2 == "TOPIC" {
      for (i = 1; i <= NF; i++) if ($i == "LAG") col = i
      next
    }
    col > 0 && $col ~ /^-?[0-9]+$/ { sum += $col }
    END {
      if (col == 0) exit 1
      printf "%d", sum + 0
    }
  ' <<<"$out")"; then
    printf 'could not parse a LAG column from kafka-consumer-groups output\n' >&2
    return 1
  fi
  printf '%s' "$lag"
}

wait_for_lag_zero() {
  local phase="$1" deadline=$((SECONDS + LAG_WAIT_TIMEOUT)) lag="" last_err=""
  local errfile="$BIN_DIR/kafka-lag.err"
  while (( SECONDS < deadline )); do
    if lag="$(kafka_group_lag 2>"$errfile")"; then
      last_err=""
      if [[ "$lag" == "0" ]]; then
        return 0
      fi
    else
      lag="unknown"
      last_err="$(tail -n 1 "$errfile" 2>/dev/null || true)"
    fi
    sleep 2
  done

  local hint="inspect with: docker compose -f $COMPOSE_FILE exec ${KAFKA_CONTAINER_OK:-${KAFKA_CONTAINER:-kafka}} ${KAFKA_CLI_OK:-kafka-consumer-groups} --bootstrap-server ${KAFKA_BOOTSTRAP_OK:-${KAFKA_BOOTSTRAP:-kafka:19092}} --describe --group $AGENT_EVENTS_GROUP"
  local detail="last lag=${lag:-unknown}"
  [[ -n "$last_err" ]] && detail="$detail; last error: $last_err"
  if [[ "$REQUIRE_LAG_ZERO" == "1" ]]; then
    fail "Kafka consumer lag for $AGENT_EVENTS_GROUP did not reach 0 (${phase}) within ${LAG_WAIT_TIMEOUT}s: $detail. $hint"
  fi
  warn "Kafka consumer lag for $AGENT_EVENTS_GROUP is ${lag:-unknown} (${phase}) after ${LAG_WAIT_TIMEOUT}s: $detail; continuing"
}

# Prints queued|running|waiting_approval|oldest_active_age_seconds.
agent_queue_stats() {
  local out
  if ! out="$("${COMPOSE[@]}" exec -T postgres psql -U nonoka -d nonoka -tA -F '|' -c "
SELECT count(*) FILTER (WHERE status = 'queued'),
       count(*) FILTER (WHERE status = 'running'),
       count(*) FILTER (WHERE status = 'waiting_approval'),
       round(COALESCE(EXTRACT(EPOCH FROM now() - min(created_at) FILTER (WHERE status IN ('queued','running'))), 0)::numeric, 3)
FROM agent_runs" 2>/dev/null)"; then
    printf 'agent_queue_stats: psql query failed\n' >&2
    return 1
  fi
  printf '%s\n' "$out" | tail -n 1 | tr -d '[:space:]'
}

wait_for_agent_queue_idle() {
  local phase="$1" deadline=$((SECONDS + QUEUE_DRAIN_TIMEOUT))
  local stats q=0 r=0 w=0 age=0 stats_ok=0
  while (( SECONDS < deadline )); do
    if stats="$(agent_queue_stats 2>/dev/null)"; then
      stats_ok=1
      IFS='|' read -r q r w age <<<"$stats"
      q="${q:-0}"; r="${r:-0}"; w="${w:-0}"; age="${age:-0}"
      if (( q + r == 0 )); then
        return 0
      fi
    fi
    sleep 2
  done

  local detail="queued=$q running=$r waiting_approval=$w oldest_active_age=${age}s"
  if (( stats_ok == 0 )); then
    detail="could not read agent_runs (is the postgres container healthy?)"
  fi
  local hint="inspect with: docker compose -f $COMPOSE_FILE exec postgres psql -U nonoka -d nonoka -c \"SELECT id, status, created_at, attempts FROM agent_runs WHERE status IN ('queued','running','waiting_approval') ORDER BY created_at LIMIT 20;\""
  if [[ "$REQUIRE_QUEUE_IDLE" == "1" ]]; then
    fail "agent_runs did not drain (${phase}) within ${QUEUE_DRAIN_TIMEOUT}s: $detail. $hint. Increase QUEUE_DRAIN_TIMEOUT or clear stale runs; set REQUIRE_QUEUE_IDLE=0 to continue with a warning."
  fi
  warn "agent_runs still active (${phase}) after ${QUEUE_DRAIN_TIMEOUT}s: $detail. $hint; continuing"
}

capture_queue_stats() {
  local prefix="$1" phase="$2" stats q r w age active
  if ! stats="$(agent_queue_stats)"; then
    printf 'error=agent_queue_stats failed during %s\n' "$phase" >"$prefix-queue-$phase.txt"
    return 1
  fi
  IFS='|' read -r q r w age <<<"$stats"
  q="${q:-0}"; r="${r:-0}"; w="${w:-0}"; age="${age:-0}"
  active=$(( q + r ))
  {
    printf 'phase=%s\n' "$phase"
    printf 'queued=%s\n' "$q"
    printf 'running=%s\n' "$r"
    printf 'waiting_approval=%s\n' "$w"
    printf 'active=%s\n' "$active"
    printf 'oldest_active_age_seconds=%s\n' "$age"
    printf 'captured_at=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  } >"$prefix-queue-$phase.txt"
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

scrape_service_metrics() {
  local service="$1" port="$2" phase="$3" prefix="$4"
  local -a ids=()
  mapfile -t ids < <("${COMPOSE[@]}" ps -q "$service" 2>/dev/null || true)
  if (( ${#ids[@]} == 0 )); then
    echo "no $service containers found" >"$prefix-metrics-$phase-$service.txt"
    return 0
  fi
  local id name out ip
  for id in "${ids[@]}"; do
    name="$(docker inspect -f '{{.Name}}' "$id" 2>/dev/null | sed 's#^/##' || true)"
    [[ -n "$name" ]] || name="$id"
    out="$prefix-metrics-$phase-$name.txt"
    if docker exec "$id" wget -qO- "http://127.0.0.1:$port/metrics" >"$out" 2>/dev/null && [[ -s "$out" ]]; then
      continue
    fi
    ip="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$id" 2>/dev/null || true)"
    if [[ -n "$ip" ]] && curl -fsS --max-time 5 "http://$ip:$port/metrics" >"$out" 2>/dev/null; then
      continue
    fi
    echo "metrics endpoint unreachable for $name (port $port)" >"$out"
  done
}

scrape_combo_metrics() {
  local prefix="$1" phase="$2"
  scrape_service_metrics agent-worker 8091 "$phase" "$prefix"
  scrape_service_metrics msgworker 9001 "$phase" "$prefix"
}

capture_consumer_group() {
  local prefix="$1" out rc=0
  out="$(kafka_describe_group 2>&1)" || rc=$?
  if (( rc == 2 )); then
    out="consumer group $AGENT_EVENTS_GROUP does not exist yet (no committed traffic)"
  fi
  printf '%s\n' "$out" >"$prefix-consumer-group.txt"
}

# write_metrics_delta computes after-before for every nonoka_* series and a small
# summary consumed by write_summary. Cumulative process counters are never
# reported as a single combination's result.
write_metrics_delta() {
  local prefix="$1"
  if ! command -v python3 >/dev/null 2>&1; then
    echo "python3 is required to compute before/after metric deltas; raw scrapes are kept" \
      >"$prefix-metrics-delta.txt"
    return 0
  fi
  python3 - "$prefix" <<'PY'
import glob
import json
import os
import sys

prefix = sys.argv[1]


def load(pattern):
    samples = {}
    files = glob.glob(pattern)
    for path in files:
        try:
            handle = open(path, encoding="utf-8", errors="replace")
        except OSError:
            continue
        with handle:
            for line in handle:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                try:
                    key, raw = line.rsplit(" ", 1)
                    value = float(raw)
                except ValueError:
                    continue
                if not key.startswith("nonoka_"):
                    continue
                samples[key] = samples.get(key, 0.0) + value
    return samples, files


def load_service(phase, service):
    return load(os.path.join(os.path.dirname(prefix), f"{os.path.basename(prefix)}-metrics-{phase}-*{service}*.txt"))


before_agent, before_agent_files = load_service("before", "agent-worker")
after_agent, after_agent_files = load_service("after", "agent-worker")
before_msg, before_msg_files = load_service("before", "msgworker")
after_msg, after_msg_files = load_service("after", "msgworker")

before = {}
for source in (before_agent, before_msg):
    for key, value in source.items():
        before[key] = before.get(key, 0.0) + value
after = {}
for source in (after_agent, after_msg):
    for key, value in source.items():
        after[key] = after.get(key, 0.0) + value

series = {}
negative = 0
non_counter_decreases = 0


def is_counter(key):
    name = key.split("{", 1)[0]
    return name.endswith(("_total", "_count", "_sum", "_bucket"))


for key in set(before) | set(after):
    value = after.get(key, 0.0) - before.get(key, 0.0)
    series[key] = value
    if value < -1e-9:
        # Gauges and timestamp series legitimately move down (leader changes,
        # last-success timestamps). Only cumulative counters indicate a
        # process restart during the measured window.
        if is_counter(key):
            negative += 1
        else:
            non_counter_decreases += 1


def metric_name(key):
    return key.split("{", 1)[0]


def total(name):
    return sum(value for key, value in series.items() if metric_name(key) == name)


def label_total(name, fragment):
    return sum(value for key, value in series.items() if metric_name(key) == name and fragment in key)


def mean_ms(seconds, count):
    if count <= 0:
        return None
    return max(seconds, 0.0) / count * 1000.0


runs_executed = total("nonoka_agent_worker_runs_total")
claim_batches = total("nonoka_agent_worker_claim_batch_size_count")
claim_seconds = total("nonoka_agent_worker_claim_batch_duration_seconds_sum")
run_count = total("nonoka_agent_worker_run_duration_seconds_count")
run_seconds = total("nonoka_agent_worker_run_duration_seconds_sum")
queue_wait_count = total("nonoka_agent_queue_wait_seconds_count")
queue_wait_seconds = total("nonoka_agent_queue_wait_seconds_sum")
dispatch_age_count = total("nonoka_agent_worker_dispatch_event_age_seconds_count")
dispatch_age_seconds = total("nonoka_agent_worker_dispatch_event_age_seconds_sum")
outbox_age_count = total("nonoka_agent_outbox_publish_age_seconds_count")
outbox_age_seconds = total("nonoka_agent_outbox_publish_age_seconds_sum")

summary = {
    "runs_executed": runs_executed,
    "run_duration_mean_ms": mean_ms(run_seconds, run_count),
    "claim_batches": claim_batches,
    "claim_batch_mean": (total("nonoka_agent_worker_claim_batch_size_sum") / claim_batches) if claim_batches > 0 else None,
    "claim_duration_mean_ms": mean_ms(claim_seconds, claim_batches),
    "queue_wait_mean_ms": mean_ms(queue_wait_seconds, queue_wait_count),
    "dispatch_success": label_total("nonoka_agent_worker_dispatch_total", 'result="success"'),
    "dispatch_failure": label_total("nonoka_agent_worker_dispatch_total", 'result="failure"'),
    "dispatch_event_age_count": dispatch_age_count,
    "dispatch_event_age_mean_ms": mean_ms(dispatch_age_seconds, dispatch_age_count),
    "outbox_publish_age_count": outbox_age_count,
    "outbox_publish_age_mean_ms": mean_ms(outbox_age_seconds, outbox_age_count),
}

payload = {
    "worker_files": {
        "agent_worker_before": len(before_agent_files),
        "agent_worker_after": len(after_agent_files),
        "msgworker_before": len(before_msg_files),
        "msgworker_after": len(after_msg_files),
    },
    "negative_series": negative,
    "non_counter_decreases": non_counter_decreases,
    "summary": summary,
    "series": {key: value for key, value in series.items() if abs(value) > 1e-12},
}

with open(prefix + "-metrics-delta.json", "w", encoding="utf-8") as handle:
    json.dump(payload, handle, indent=2, sort_keys=True)
PY
}

write_environment() {
  local compose_rel="$COMPOSE_FILE"
  if [[ "$compose_rel" == "$ROOT/"* ]]; then
    compose_rel="${compose_rel#"$ROOT/"}"
  fi
  cat >"$OUT_DIR/environment.txt" <<EOF
compose_file=$compose_rel
git_commit=$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo unknown)
host=$(hostname)
kernel=$(uname -sr)
cpus=$(nproc)
memory=$(awk '/^MemTotal:/{printf "%.1fGiB", $2/1024/1024}' /proc/meminfo)
postgres_max_connections=$POSTGRES_MAX_CONNECTIONS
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
msg_workers=$MSG_WORKERS
agent_events_group=$AGENT_EVENTS_GROUP
lag_wait_timeout=$LAG_WAIT_TIMEOUT
queue_drain_timeout=$QUEUE_DRAIN_TIMEOUT
require_lag_zero=$REQUIRE_LAG_ZERO
require_queue_idle=$REQUIRE_QUEUE_IDLE
kafka_container=${KAFKA_CONTAINER:-auto}
kafka_bootstrap=${KAFKA_BOOTSTRAP:-auto}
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
- Isolation: pre- and post-window gates wait for Kafka lag 0 and \`agent_runs\`
  to drain. Worker counters below are after-before deltas, not cumulative
  process totals.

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


def parse_kv(path):
    data = {}
    try:
        with open(path, encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if "=" in line:
                    key, value = line.split("=", 1)
                    data[key] = value
    except OSError:
        pass
    return data


def load_delta(partitions, replicas):
    path = os.path.join(out, f"replicas-{replicas}-partitions-{partitions}-metrics-delta.json")
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return {}


def fmt(value, spec="{:.0f}"):
    if value is None:
        return "?"
    try:
        return spec.format(value)
    except (TypeError, ValueError):
        return "?"


def queue_cell(data):
    return f"{data.get('queued', '?')}/{data.get('running', '?')}/{data.get('waiting_approval', '?')}"


print()
print("## Server-side deltas (after - before)")
print()
print("Counters and histograms are deltas between the pre- and post-window scrapes.")
print("The raw after scrape is kept for debugging and is never treated as this")
print("combination's work.")
print()
print("| replicas | partitions | queue before q/r/w | queue at end q/r/w | oldest at end s | queue after drain q/r | runs executed | dispatch ok | claim batches | claim mean ms | run mean ms | queue wait mean ms | event age mean ms | outbox age mean ms |")
print("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
missing_deltas = []
resets = []
for partitions, replicas, _ in sorted(rows):
    stem = os.path.join(out, f"replicas-{replicas}-partitions-{partitions}")
    before = parse_kv(f"{stem}-queue-before.txt")
    at_end = parse_kv(f"{stem}-queue-at-end.txt")
    after = parse_kv(f"{stem}-queue-after.txt")
    delta = load_delta(partitions, replicas)
    summary = delta.get("summary", {})
    if not delta:
        missing_deltas.append((replicas, partitions))
    if delta.get("negative_series", 0) > 0:
        resets.append((replicas, partitions))
    print(
        f"| {replicas} | {partitions} | {queue_cell(before)} | {queue_cell(at_end)} | "
        f"{at_end.get('oldest_active_age_seconds', '?')} | {queue_cell(after)} | "
        f"{fmt(summary.get('runs_executed'))} | "
        f"{fmt(summary.get('dispatch_success'))} | "
        f"{fmt(summary.get('claim_batches'))} | "
        f"{fmt(summary.get('claim_duration_mean_ms'), '{:.2f}')} | "
        f"{fmt(summary.get('run_duration_mean_ms'), '{:.2f}')} | "
        f"{fmt(summary.get('queue_wait_mean_ms'), '{:.2f}')} | "
        f"{fmt(summary.get('dispatch_event_age_mean_ms'), '{:.2f}')} | "
        f"{fmt(summary.get('outbox_publish_age_mean_ms'), '{:.2f}')} |"
    )

for replicas, partitions in missing_deltas:
    print()
    print(f"_No metrics delta for replicas={replicas} partitions={partitions}; python3 may be unavailable._")
for replicas, partitions in resets:
    print()
    print(f"_Counter reset detected for replicas={replicas} partitions={partitions} (a worker restarted mid-combination); treat its delta as contaminated._")

print()
print("Metrics scrapes are split before/after for agent-worker and msgworker;")
print("the deltas are in `replicas-<n>-partitions-<p>-metrics-delta.json`.")
print("Queue snapshots are in `...-queue-before.txt`, `...-queue-at-end.txt` and")
print("`...-queue-after.txt`; the post-window gate only succeeds when queued and")
print("running both reach zero.")
print("The Kafka consumer-group dump is captured after the post-window drain.")
PY
  else
    echo "_python3 is not installed; see the per-combo JSON and raw metrics files instead._" >>"$summary"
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

    # Pre-window gate: nothing from the previous combination (or a prior
    # stack) may still be executing while this combination is measured.
    wait_for_lag_zero "pre"
    wait_for_agent_queue_idle "pre"
    capture_queue_stats "$prefix" before || fail "failed to capture pre-window queue stats for replicas=$replicas partitions=$partitions"
    scrape_combo_metrics "$prefix" before

    run_generator "$replicas" "$partitions" "$prefix"
    capture_queue_stats "$prefix" at-end || fail "failed to capture queue stats at generator end for replicas=$replicas partitions=$partitions"

    # Post-window gate: let the dispatcher consume every trigger and let every
    # queued/running run finish before scraping the final state.
    wait_for_lag_zero "post"
    wait_for_agent_queue_idle "post"
    scrape_combo_metrics "$prefix" after
    capture_queue_stats "$prefix" after || fail "failed to capture post-window queue stats for replicas=$replicas partitions=$partitions"
    capture_consumer_group "$prefix"
    write_metrics_delta "$prefix"
    info "combo done: replicas=$replicas partitions=$partitions -> $prefix.json"
  done
done

write_summary
info "reports: $OUT_DIR"
info "summary: $OUT_DIR/summary.md"
if [[ "$KEEP" == "1" ]]; then
  info "KEEP=1: scale stack left running"
fi
