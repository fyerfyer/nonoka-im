#!/usr/bin/env bash
#
# agent-perf.sh — reproducible Agent queue/claim/poll baseline.
#
# Starts docker-compose.test.yml dependencies (PostgreSQL on 127.0.0.1:5433),
# builds cmd/agent-bench, runs the enqueue/claim/poll matrix and writes one
# compact JSON report per scenario under
# test/loadtest/reports/agent-perf-<timestamp>/.
#
# This is a database-only lab tool: it does not start agent-worker, Kafka,
# Redis, Bifrost or a model. The numbers are local relative measurements, not a
# production SLA.
#
# Run it against a quiesced test database. The deep poll scenario can hold
# table locks for seconds to minutes on a busy host, and integration tests that
# TRUNCATE the agent tables will wait behind it.
#
# Environment:
#   RUNS=200                rows per enqueue/claim scenario
#   HOT_RUNS=$RUNS          rows per hot-agent scenario
#   CONCURRENCY not used directly; the matrix uses c8 and c32
#   POLL_RUNS=100000        queue depth seeded for QueuedRuns(64)
#   POLL_POLLS=20           QueuedRuns calls in the poll scenario
#   POLL_CONCURRENCY=1      concurrent pollers (use 1 for latency comparison)
#   AGENT_BENCH_DSN=...     PostgreSQL DSN (defaults to the test stack)
#   OUT_DIR=...             report directory
#   SKIP_DEPS=1             do not start dependencies (they must already be up)
#   KEEP_DEPS=1             keep dependencies running after the run
#
# Examples:
#   ./scripts/agent-perf.sh
#   RUNS=500 POLL_RUNS=100000 ./scripts/agent-perf.sh
#   SKIP_DEPS=1 KEEP_DEPS=1 ./scripts/agent-perf.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
DSN="${AGENT_BENCH_DSN:-host=127.0.0.1 user=postgres password=root dbname=nonoka_im_test port=5433 sslmode=disable}"
RUNS="${RUNS:-200}"
HOT_RUNS="${HOT_RUNS:-$RUNS}"
POLL_RUNS="${POLL_RUNS:-100000}"
POLL_POLLS="${POLL_POLLS:-20}"
POLL_CONCURRENCY="${POLL_CONCURRENCY:-1}"
SKIP_DEPS="${SKIP_DEPS:-0}"
KEEP_DEPS="${KEEP_DEPS:-0}"
OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/agent-perf-$(date +%Y%m%d-%H%M%S)}"
COMPOSE=(docker compose -f "$ROOT/docker-compose.test.yml")
BENCH_TMP="$(mktemp -d "${TMPDIR:-/tmp}/nonoka-agent-bench.XXXXXX")"
DEPS_STARTED=0

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

info() {
  echo "==> $*"
}

cleanup() {
  local status=$?
  if [[ "$DEPS_STARTED" == "1" && "$KEEP_DEPS" != "1" ]]; then
    info "stopping test dependencies (set KEEP_DEPS=1 to keep them)"
    make -C "$ROOT" test-deps-down >/dev/null 2>&1 || true
  fi
  rm -rf "$BENCH_TMP"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

build_bench() {
  info "building cmd/agent-bench"
  (cd "$ROOT" && go build -o "$BENCH_TMP/agent-bench" ./cmd/agent-bench)
}

wait_for_postgres() {
  local i
  for i in $(seq 1 90); do
    if "${COMPOSE[@]}" exec -T postgres-test pg_isready -U postgres -d nonoka_im_test >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  fail "PostgreSQL did not become ready on 127.0.0.1:5433 within 90s"
}

start_deps() {
  if [[ "$SKIP_DEPS" == "1" ]]; then
    info "SKIP_DEPS=1: using the PostgreSQL at $DSN"
    return 0
  fi
  command -v docker >/dev/null 2>&1 || fail "docker is not installed; install Docker or set SKIP_DEPS=1 with a reachable test PostgreSQL"
  docker info >/dev/null 2>&1 || fail "Docker daemon is not reachable; start Docker or set SKIP_DEPS=1 with a reachable test PostgreSQL"

  # If postgres-test was already running, do not tear down the user's stack on
  # exit. make test-deps-up is safe to run again.
  if ! "${COMPOSE[@]}" ps --services --filter status=running 2>/dev/null | grep -qx 'postgres-test'; then
    DEPS_STARTED=1
    info "starting test dependencies"
    make -C "$ROOT" test-deps-up
  else
    info "test dependencies already running"
    make -C "$ROOT" test-deps-up >/dev/null
  fi
  wait_for_postgres
}

run_case() {
  local name="$1"
  shift
  info "run $name"
  if ! "$BENCH_TMP/agent-bench" -dsn "$DSN" -json -cleanup=true "$@" \
    > "$OUT_DIR/$name.json" 2> "$OUT_DIR/$name.log"; then
    fail "scenario $name failed; inspect $OUT_DIR/$name.json and $OUT_DIR/$name.log"
  fi
  printf '    -> %s\n' "$OUT_DIR/$name.json"
}

build_bench
start_deps
mkdir -p "$OUT_DIR"

# Matrix mirrors the baseline table in docs/agent-concurrency-2026-12.md.
run_case enqueue-distinct-c8      -mode=enqueue -runs="$RUNS"     -concurrency=8
run_case enqueue-distinct-c32     -mode=enqueue -runs="$RUNS"     -concurrency=32
run_case claim-distinct-c8        -mode=claim   -runs="$RUNS"     -concurrency=8
run_case claim-distinct-c32       -mode=claim   -runs="$RUNS"     -concurrency=32
run_case claim-hot-c8             -mode=claim   -runs="$HOT_RUNS" -concurrency=8  -hot-agent=true
run_case claim-hot-c32            -mode=claim   -runs="$HOT_RUNS" -concurrency=32 -hot-agent=true
run_case claim-hot-quota-c8       -mode=claim   -runs="$HOT_RUNS" -concurrency=8  -hot-agent=true -quota=true
run_case claim-hot-quota-c32      -mode=claim   -runs="$HOT_RUNS" -concurrency=32 -hot-agent=true -quota=true
run_case claim-batch-distinct-c8  -mode=claim   -runs="$RUNS"     -concurrency=8  -batch=true -batch-size=16
run_case claim-batch-distinct-c32 -mode=claim   -runs="$RUNS"     -concurrency=32 -batch=true -batch-size=16
run_case claim-batch-hot-c32      -mode=claim   -runs="$HOT_RUNS" -concurrency=32 -hot-agent=true -batch=true -batch-size=16
run_case usage-distinct-c8        -mode=usage   -runs="$RUNS"     -concurrency=8
run_case usage-distinct-c32       -mode=usage   -runs="$RUNS"     -concurrency=32
run_case usage-hot-c8             -mode=usage   -runs="$HOT_RUNS" -concurrency=8  -hot-agent=true
run_case usage-hot-c32            -mode=usage   -runs="$HOT_RUNS" -concurrency=32 -hot-agent=true
run_case usage-hot-buffer-c8      -mode=usage   -runs="$HOT_RUNS" -concurrency=8  -hot-agent=true -buffer=true
run_case usage-hot-buffer-c32     -mode=usage   -runs="$HOT_RUNS" -concurrency=32 -hot-agent=true -buffer=true
run_case "poll-64-$POLL_RUNS"     -mode=poll    -runs="$POLL_RUNS" -polls="$POLL_POLLS" -concurrency="$POLL_CONCURRENCY"

: > "$OUT_DIR/summary.jsonl"
for report in "$OUT_DIR"/*.json; do
  [[ -e "$report" ]] || continue
  cat "$report" >> "$OUT_DIR/summary.jsonl"
done

echo
info "reports: $OUT_DIR"
if command -v python3 >/dev/null 2>&1; then
  python3 - "$OUT_DIR/summary.jsonl" <<'PY'
import json
import sys

print(f"{'scenario':28} {'conc':>4} {'throughput/s':>12} {'p50 ms':>8} {'p95 ms':>8} {'p99 ms':>8} {'errors':>6} {'ok':>4}")
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
rows.sort(key=lambda row: (row["scenario"], row["concurrency"]))
for row in rows:
    lat = row.get("latency_ms", {})
    print(
        f"{row['scenario']:28} {row['concurrency']:4d} {row['throughput_per_sec']:12.1f} "
        f"{lat.get('p50_ms', 0):8.2f} {lat.get('p95_ms', 0):8.2f} {lat.get('p99_ms', 0):8.2f} "
        f"{row.get('errors', 0):6d} {str(row.get('ok', False)):>4}"
    )
PY
fi
