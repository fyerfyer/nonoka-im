#!/bin/sh
# Create the six-node Redis Cluster used by deploy/compose/cluster.yml.
#
# The compose file pins each Redis node to a fixed IPv4 address on a dedicated
# bridge network and passes those addresses in REDIS_NODES. Redis announces the
# fixed IP (--cluster-announce-ip) so go-redis can reach every node after a
# MOVED/ASK redirect; service names are only used as client seed addresses.
#
# Idempotent: if the cluster already reports cluster_state:ok the script exits
# without touching slot assignments, so restarting the stack is safe.
set -eu

nodes="${REDIS_NODES:?REDIS_NODES must contain space-separated host:port pairs}"
replicas="${REDIS_CLUSTER_REPLICAS:-1}"
port="${REDIS_PORT:-6379}"

first_node=""
for node in $nodes; do
  if [ -z "$first_node" ]; then
    first_node="$node"
  fi
done
if [ -z "$first_node" ]; then
  echo "redis-cluster-init: REDIS_NODES is empty" >&2
  exit 1
fi

first_host="${first_node%%:*}"

echo "redis-cluster-init: waiting for cluster-enabled nodes: $nodes"
for node in $nodes; do
  host="${node%%:*}"
  until redis-cli -h "$host" -p "$port" info cluster 2>/dev/null | grep -q 'cluster_enabled:1'; do
    echo "redis-cluster-init: waiting for $node"
    sleep 1
  done
done

if redis-cli -h "$first_host" -p "$port" cluster info 2>/dev/null | grep -q 'cluster_state:ok'; then
  echo "redis-cluster-init: cluster already formed"
  redis-cli -h "$first_host" -p "$port" cluster info
  exit 0
fi

echo "redis-cluster-init: creating cluster with replicas=$replicas"
# Intentional word splitting: the env var is a space-separated node list.
# shellcheck disable=SC2086
redis-cli --cluster create $nodes --cluster-replicas "$replicas" --cluster-yes

echo "redis-cluster-init: waiting for cluster_state:ok"
i=0
while ! redis-cli -h "$first_host" -p "$port" cluster info 2>/dev/null | grep -q 'cluster_state:ok'; do
  i=$((i + 1))
  if [ "$i" -gt 60 ]; then
    echo "redis-cluster-init: cluster did not become healthy in 60s" >&2
    redis-cli -h "$first_host" -p "$port" cluster info || true
    exit 1
  fi
  sleep 1
done

redis-cli -h "$first_host" -p "$port" cluster info
redis-cli -h "$first_host" -p "$port" cluster nodes
