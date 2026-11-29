#!/usr/bin/env bash
#
# loadtest-baseline.sh — reproducible P2P/group load-test matrix.
#
# The script builds bin/loadtest, registers a token pool per user count with
# -setup-only (so bcrypt/login cost is outside the measured window), then runs
# the matrix below. It never starts Docker services; point BASE_URL/WS_URL at
# an already-running stack or it fails with a clear error.
#
# Default matrix:
#   P2P   100 users @ 1 and 2 msg/s/user
#   P2P   300 users @ 1 and 2 msg/s/user
#   P2P  1000 users @ 1 and 2 msg/s/user
#   group 100 users @ 1 msg/s/user
#
# Overridable environment:
#   BASE_URL          HTTP API (default http://127.0.0.1:8000)
#   WS_URL            WebSocket gateway (default derived from port 8000)
#   GATEWAYS          comma-separated WS gateways; overrides WS_URL
#   MODE              raw (default) or sdk
#   DURATION          measured window (default 60s; bare numbers mean seconds)
#   WARMUP            warmup window (default 5s)
#   COOLDOWN          post-test drain window (default 5s)
#   MSG_SIZE          payload bytes (default 128)
#   SETUP_CONCURRENCY concurrent register/login + connects (default 8)
#   SKIP_SETUP=1      reuse existing token files; never register users
#   OUT_DIR           JSON report directory (default test/loadtest/reports/baseline-<ts>)
#   TOKENS_DIR        token cache directory (default ${TMPDIR:-/tmp}/nonoka-loadtest-tokens)
#   P2P_USERS         user counts (default "100 300 1000")
#   P2P_RATES         rates per user (default "1 2")
#   GROUP_USERS       group size (default 100)
#   GROUP_RATE        group rate per user (default 1)
#   BIN               loadtest binary path (default <repo>/bin/loadtest)
#
# Examples:
#   ./scripts/loadtest-baseline.sh
#   DURATION=30s COOLDOWN=10s P2P_RATES=1 ./scripts/loadtest-baseline.sh
#   BASE_URL=http://127.0.0.1:18000 WS_URL=ws://127.0.0.1:18000/ws \
#     SKIP_SETUP=1 ./scripts/loadtest-baseline.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${BIN:-$ROOT/bin/loadtest}"
BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
WS_URL="${WS_URL:-ws://127.0.0.1:8000/ws}"
GATEWAYS="${GATEWAYS:-}"
MODE="${MODE:-raw}"
DURATION="${DURATION:-60s}"
WARMUP="${WARMUP:-5s}"
COOLDOWN="${COOLDOWN:-5s}"
MSG_SIZE="${MSG_SIZE:-128}"
SETUP_CONCURRENCY="${SETUP_CONCURRENCY:-8}"
SKIP_SETUP="${SKIP_SETUP:-0}"
OUT_DIR="${OUT_DIR:-$ROOT/test/loadtest/reports/baseline-$(date +%Y%m%d-%H%M%S)}"
TOKENS_DIR="${TOKENS_DIR:-${TMPDIR:-/tmp}/nonoka-loadtest-tokens}"
P2P_USERS="${P2P_USERS:-100 300 1000}"
P2P_RATES="${P2P_RATES:-1 2}"
GROUP_USERS="${GROUP_USERS:-100}"
GROUP_RATE="${GROUP_RATE:-1}"

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

info() {
  echo "==> $*"
}

# Go durations need a unit; accept bare integers as seconds.
normalize_duration() {
  local value="$1"
  if [[ "$value" =~ ^[0-9]+$ ]]; then
    echo "${value}s"
  else
    echo "$value"
  fi
}

token_file_for() {
  echo "$TOKENS_DIR/tokens-$1.csv"
}

count_token_lines() {
  local file="$1"
  # grep exits 1 when there are no usable lines; treat that as zero.
  grep -c -v -e '^[[:space:]]*$' -e '^[[:space:]]*#' "$file" 2>/dev/null || echo 0
}

setup_tokens() {
  local n="$1"
  local file
  file="$(token_file_for "$n")"

  if [[ -f "$file" ]]; then
    local have
    have="$(count_token_lines "$file")"
    if (( have >= n )); then
      info "Reusing $have cached tokens for $n users: $file"
      return 0
    fi
  fi

  if [[ "$SKIP_SETUP" == "1" ]]; then
    fail "SKIP_SETUP=1 but $file is missing or has fewer than $n tokens; run once without SKIP_SETUP (or delete $TOKENS_DIR)"
  fi

  info "Registering/logging in $n users (this is outside the measured window)"
  mkdir -p "$TOKENS_DIR"
  if ! "$BIN" \
    -setup-only \
    -users "$n" \
    -setup-concurrency "$SETUP_CONCURRENCY" \
    -base-url "$BASE_URL" \
    -timeout 10s \
    -tokens-out "$file"; then
    fail "token setup failed for $n users; is the API at $BASE_URL running and reachable?"
  fi
}

run_case() {
  local chat="$1"
  local n="$2"
  local rate="$3"
  local tokens="$4"
  local name="$5"
  local out="$OUT_DIR/$name.json"
  local -a args=(
    -mode "$MODE"
    -chat-mode "$chat"
    -users "$n"
    -msg-rate "$rate"
    -msg-size "$MSG_SIZE"
    -duration "$DURATION"
    -warmup "$WARMUP"
    -cooldown "$COOLDOWN"
    -tokens-file "$tokens"
    -base-url "$BASE_URL"
    -out "$out"
  )

  if [[ -n "$GATEWAYS" ]]; then
    args+=(-gateways "$GATEWAYS")
  else
    args+=(-ws-url "$WS_URL")
  fi

  info "Running $name (chat=$chat users=$n rate=${rate}/s duration=$DURATION)"
  if ! "$BIN" "${args[@]}"; then
    fail "$name failed; see output above"
  fi
  info "Report: $out"
}

main() {
  DURATION="$(normalize_duration "$DURATION")"
  WARMUP="$(normalize_duration "$WARMUP")"
  COOLDOWN="$(normalize_duration "$COOLDOWN")"

  command -v go >/dev/null 2>&1 || fail "Go toolchain not found in PATH"

  info "Building $BIN"
  mkdir -p "$(dirname -- "$BIN")"
  if ! (cd "$ROOT" && go build -o "$BIN" ./test/loadtest); then
    fail "failed to build ./test/loadtest"
  fi

  command -v curl >/dev/null 2>&1 || fail "curl is required for the reachability check"
  if ! curl -sS --max-time 5 -o /dev/null "$BASE_URL"; then
    fail "cannot reach $BASE_URL. Start the stack first (make demo) or set BASE_URL/WS_URL to a running gateway (see test/loadtest/README.md)."
  fi

  mkdir -p "$OUT_DIR"
  info "Reports: $OUT_DIR"
  info "Tokens:  $TOKENS_DIR (JWT TTL is typically 1h; delete this dir to force fresh users)"
  info "For a clean baseline: restart msgworker and wait for Kafka consumer-group lag 0 before running."
  echo

  # Register all required token pools before any measured run. Plain string
  # dedupe keeps this portable to bash 3.2 (macOS default).
  local seen=" "
  local n rate
  for n in $P2P_USERS $GROUP_USERS; do
    case "$seen" in
      *" $n "*) continue ;;
    esac
    seen="$seen$n "
    setup_tokens "$n"
  done
  echo

  for rate in $P2P_RATES; do
    for n in $P2P_USERS; do
      run_case p2p "$n" "$rate" "$(token_file_for "$n")" "p2p-${n}u-rate${rate}"
    done
  done

  run_case group "$GROUP_USERS" "$GROUP_RATE" "$(token_file_for "$GROUP_USERS")" "group-${GROUP_USERS}u-rate${GROUP_RATE}"

  echo
  info "Baseline complete. JSON reports:"
  ls -1 "$OUT_DIR"
}

main "$@"
