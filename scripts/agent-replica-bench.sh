#!/usr/bin/env bash
#
# agent-replica-bench.sh — start the scale stack with the fake Agent runtime and
# N agent-worker replicas, then print the Kafka partition/consumer-group view.
# Use it to validate that replica count <= agent-events partitions and that the
# group distributes partitions evenly. It does not generate traffic; drive the
# UI or test/loadtest against the running stack afterwards.
#
# Environment:
#   REPLICAS=4                 agent-worker replicas
#   AGENT_FAKE_RUNTIME_DELAY=150ms
#   KEEP=1                     leave the stack running (default: stop on exit)
#   KAFKA_AGENT_EVENT_PARTITIONS=64
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
REPLICAS="${REPLICAS:-4}"
DELAY="${AGENT_FAKE_RUNTIME_DELAY:-150ms}"
KEEP="${KEEP:-0}"
COMPOSE=(docker compose -f "$ROOT/docker-compose.scale.yml")

info() { echo "==> $*"; }

cleanup() {
  if [[ "$KEEP" != "1" ]]; then
    info "stopping scale stack (set KEEP=1 to keep it)"
    "${COMPOSE[@]}" down -v >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT INT TERM

command -v docker >/dev/null 2>&1 || { echo "docker is required" >&2; exit 1; }
docker info >/dev/null 2>&1 || { echo "docker daemon is not reachable" >&2; exit 1; }

info "starting scale stack with AGENT_FAKE_RUNTIME=1, replicas=$REPLICAS"
AGENT_FAKE_RUNTIME=1 AGENT_FAKE_RUNTIME_DELAY="$DELAY" \
  AGENT_WORKER_REPLICAS="$REPLICAS" \
  KAFKA_AGENT_EVENT_PARTITIONS="${KAFKA_AGENT_EVENT_PARTITIONS:-64}" \
  make -C "$ROOT" demo-scale

info "waiting for agent-worker containers"
for _ in $(seq 1 60); do
  containers="$(docker ps --filter 'label=com.docker.compose.service=agent-worker' --format '{{.ID}}' | wc -l | tr -d ' ')"
  if [[ "$containers" -ge "$REPLICAS" ]]; then
    break
  fi
  sleep 2
done

info "agent-worker replicas"
docker ps --filter 'label=com.docker.compose.service=agent-worker' \
  --format 'table {{.Names}}\t{{.Status}}'

info "agent-events topic"
"${COMPOSE[@]}" exec -T kafka kafka-topics --bootstrap-server kafka:19092 \
  --describe --topic agent-events | head -20 || true

info "consumer group"
"${COMPOSE[@]}" exec -T kafka kafka-consumer-groups --bootstrap-server kafka:19092 \
  --describe --group "${AGENT_EVENTS_GROUP:-nonoka-agent-worker}" || true

info "done. Reproduce traffic with the UI or test/loadtest, then inspect:"
echo "  docker compose -f docker-compose.scale.yml logs -f agent-worker"
echo "  curl -s http://127.0.0.1:8001/metrics | grep nonoka_agent_"
