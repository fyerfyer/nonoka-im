#!/usr/bin/env bash
# Shared helpers for benchmark/fault scripts. Source this file; do not execute it.
#
# The helpers deliberately depend only on bash, curl, docker (optional), awk
# and the Prometheus text exposition format. Callers own logging and exit codes.
#
# Caller-provided globals:
#   BENCH_METRICS_URLS      name=url[,name=url...] (empty = auto-discover)
#   BENCH_METRICS_DISCOVER  1 to use docker ps discovery (default 1)
#   BENCH_DOCKER_OK         set by bench_init_docker

if [[ -n "${BENCHLIB_SOURCED:-}" ]]; then
  return 0 2>/dev/null || true
fi
BENCHLIB_SOURCED=1

bench_with_timeout() {
  local seconds="$1"
  shift
  if command -v timeout >/dev/null 2>&1; then
    timeout "$seconds" "$@"
  else
    "$@"
  fi
}

bench_init_docker() {
  BENCH_DOCKER_OK=0
  if command -v docker >/dev/null 2>&1 && bench_with_timeout 5 docker ps >/dev/null 2>&1; then
    BENCH_DOCKER_OK=1
  fi
}

# Emits one target line: name|url|container. An empty url means docker exec.
bench_metrics_targets() {
  local name url container item idx host_port mapping has_port key
  local -a items=()
  local -a mappings=()
  local seen=" "
  BENCH_METRICS_DISCOVER="${BENCH_METRICS_DISCOVER:-1}"

  emit_target() {
    local n="$1" u="$2" c="$3"
    if [[ -n "$u" ]]; then
      key="url:$u"
    else
      key="exec:$n:$c"
    fi
    case "$seen" in
      *"|$key|"*) return 0 ;;
    esac
    seen="$seen|$key|"
    printf '%s|%s|%s\n' "$n" "$u" "$c"
  }

  if [[ -n "${BENCH_METRICS_URLS:-}" ]]; then
    IFS=',' read -r -a items <<< "$BENCH_METRICS_URLS"
    idx=0
    for item in "${items[@]}"; do
      item="$(printf '%s' "$item" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')"
      [[ -z "$item" ]] && continue
      idx=$((idx + 1))
      if [[ "$item" == *=* ]]; then
        name="${item%%=*}"
        url="${item#*=}"
      else
        name="metrics-$idx"
        url="$item"
      fi
      emit_target "$name" "$url" ""
    done
    return 0
  fi

  if (( BENCH_DOCKER_OK == 1 )) && [[ "$BENCH_METRICS_DISCOVER" == "1" ]]; then
    while IFS=$'\t' read -r name ports; do
      [[ -z "$name" ]] && continue
      case "$name" in
        *gateway*|*msgworker*) ;;
        *) continue ;;
      esac

      has_port=0
      if [[ -n "$ports" && "$ports" != "-" ]]; then
        IFS=',' read -r -a mappings <<< "$ports"
        for mapping in "${mappings[@]}"; do
          host_port="$(printf '%s' "$mapping" | sed -n 's/.*:\([0-9][0-9]*\)->.*/\1/p')"
          [[ -z "$host_port" ]] && continue
          emit_target "${name}-${host_port}" "http://127.0.0.1:${host_port}/metrics" "$name"
          has_port=1
        done
      fi
      if (( has_port == 0 )); then
        emit_target "$name" "" "$name"
      fi
    done < <(bench_with_timeout 5 docker ps --format '{{.Names}}\t{{.Ports}}' 2>/dev/null)
  fi

  # Known published scale/cluster ports; deduped when discovery already found
  # the same URL. /metrics shares the gateway HTTP listener.
  emit_target "gateway-1" "http://127.0.0.1:8001/metrics" ""
  emit_target "gateway-2" "http://127.0.0.1:8002/metrics" ""
}

bench_capture_one_metrics() {
  local file="$1"
  local url="$2"
  local container="$3"
  local port tmp="${file}.tmp"

  if [[ -n "$url" ]]; then
    if curl -fsS --max-time 5 -o "$tmp" "$url" 2>/dev/null && [[ -s "$tmp" ]]; then
      mv "$tmp" "$file"
      return 0
    fi
    rm -f "$tmp"
  fi

  if [[ -n "$container" ]] && (( BENCH_DOCKER_OK == 1 )); then
    port=9001
    case "$container" in
      *gateway*) port=8000 ;;
      *agent*) port=8091 ;;
    esac
    if bench_with_timeout 6 docker exec "$container" sh -c \
      "wget -qO- http://127.0.0.1:$port/metrics 2>/dev/null || curl -fsS http://127.0.0.1:$port/metrics 2>/dev/null" \
      > "$tmp" 2>/dev/null && [[ -s "$tmp" ]]; then
      mv "$tmp" "$file"
      return 0
    fi
    rm -f "$tmp"
  fi
  return 1
}

# Captures every discovered target into <dir>/*.prom.
# Sets BENCH_CAPTURE_TOTAL and BENCH_CAPTURE_OK. Returns 0 when >= 1 succeeded.
bench_capture_metrics() {
  local dir="$1"
  local log="$dir/availability.log"
  local name url container safe captured=0 total=0
  mkdir -p "$dir"
  : > "$log"

  while IFS='|' read -r name url container; do
    [[ -z "$name" ]] && continue
    total=$((total + 1))
    safe="$(printf '%s' "$name" | tr -c 'A-Za-z0-9._-' '_')"
    if bench_capture_one_metrics "$dir/$safe.prom" "$url" "$container"; then
      captured=$((captured + 1))
      printf 'OK   %s %s\n' "$name" "${url:-docker-exec:$container}" >> "$log"
    else
      printf 'FAIL %s %s\n' "$name" "${url:-docker-exec:$container}" >> "$log"
    fi
  done < <(bench_metrics_targets)

  BENCH_CAPTURE_TOTAL="$total"
  BENCH_CAPTURE_OK="$captured"
  (( captured > 0 ))
}

# Emits one name|container|pprof-port line per gateway/msgworker container.
# pprof shares the gateway HTTP listener (:8000) and the msgworker probe
# listener (:9001). Requires BENCH_DOCKER_OK=1; output is cached per process.
bench_profile_targets() {
  if [[ -n "${BENCH_PROFILE_TARGETS_CACHED+x}" ]]; then
    [[ -n "$BENCH_PROFILE_TARGETS_CACHED" ]] && printf '%s\n' "$BENCH_PROFILE_TARGETS_CACHED"
    return 0
  fi
  local name port out=""
  if (( ${BENCH_DOCKER_OK:-0} == 1 )); then
    while IFS= read -r name; do
      [[ -z "$name" ]] && continue
      case "$name" in
        *gateway*) port=8000 ;;
        *msgworker*) port=9001 ;;
        *) continue ;;
      esac
      out+="${name}|${name}|${port}"$'\n'
    done < <(bench_with_timeout 5 docker ps --format '{{.Names}}' 2>/dev/null | sort)
  fi
  BENCH_PROFILE_TARGETS_CACHED="${out%$'\n'}"
  [[ -n "$BENCH_PROFILE_TARGETS_CACHED" ]] && printf '%s\n' "$BENCH_PROFILE_TARGETS_CACHED"
  return 0
}

# Snapshots cgroup CPU accounting for every profiled container into
# <dir>/<name>.cpu.stat. Handles cgroup v2 and the v1 cpu/cpuacct layouts.
# Returns 0 when at least one snapshot was written.
bench_capture_cgroup_cpu() {
  local dir="$1"
  local name container port safe captured=0
  mkdir -p "$dir"
  while IFS='|' read -r name container port; do
    [[ -z "$container" ]] && continue
    safe="$(printf '%s' "$name" | tr -c 'A-Za-z0-9._-' '_')"
    if bench_with_timeout 5 docker exec "$container" sh -c \
      'for f in /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/cpu/cpu.stat /sys/fs/cgroup/cpuacct/cpu.stat; do if [ -r "$f" ]; then cat "$f"; exit 0; fi; done; exit 1' \
      > "$dir/$safe.cpu.stat" 2>/dev/null && [[ -s "$dir/$safe.cpu.stat" ]]; then
      captured=$((captured + 1))
    else
      rm -f "$dir/$safe.cpu.stat"
    fi
  done < <(bench_profile_targets)
  (( captured > 0 ))
}

# Writes a CPU profile into <file>. The sample window is server-side via the
# pprof seconds parameter; the docker-exec timeout only guards a hung client.
# Returns non-zero when the endpoint is disabled or the container has no wget.
bench_capture_cpu_profile() {
  local file="$1"
  local container="$2"
  local port="$3"
  local seconds="${4:-30}"
  local tmp="${file}.tmp"
  if bench_with_timeout "$((seconds + 15))" docker exec "$container" sh -c \
    "wget -qO- 'http://127.0.0.1:$port/debug/pprof/profile?seconds=$seconds' 2>/dev/null || curl -fsS 'http://127.0.0.1:$port/debug/pprof/profile?seconds=$seconds' 2>/dev/null" \
    > "$tmp" 2>/dev/null && [[ -s "$tmp" ]]; then
    mv "$tmp" "$file"
    return 0
  fi
  rm -f "$tmp"
  return 1
}

# Sums all samples whose metric name exactly matches <family> in one .prom
# file. Prints 0 and returns 1 when the family is absent (for example an
# unlabelled CounterVec with no children). Histogram suffixes do not match.
bench_prom_sum() {
  local file="$1"
  local family="$2"
  awk -v want="$family" '
    /^[[:space:]]*#/ { next }
    {
      token = $1
      name = token
      sub(/\{.*/, "", name)
      if (name != want) next
      value = $NF
      if (value !~ /^[-+]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][-+]?[0-9]+)?$/) next
      total += value
      found = 1
    }
    END {
      if (!found) { print 0; exit 1 }
      printf "%.10g\n", total
    }
  ' "$file"
}

# Sums a family across all .prom files in a snapshot directory. Prints 0 and
# returns 1 when no file exposed the family.
bench_sum_family_dir() {
  local dir="$1"
  local family="$2"
  local file value total=0 found=0
  shopt -s nullglob
  for file in "$dir"/*.prom; do
    if value="$(bench_prom_sum "$file" "$family")"; then
      found=1
    else
      value=0
    fi
    total="$(awk -v a="$total" -v b="$value" 'BEGIN { printf "%.10g", a + b }')"
  done
  shopt -u nullglob
  printf '%s\n' "$total"
  (( found == 1 ))
}

# Prints after-before. Callers must check for negative deltas (counter reset).
bench_delta() {
  local before="$1"
  local after="$2"
  awk -v b="$before" -v a="$after" 'BEGIN { printf "%.10g\n", a - b }'
}
