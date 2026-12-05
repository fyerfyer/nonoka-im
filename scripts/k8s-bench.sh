#!/usr/bin/env bash
#
# k8s-bench.sh — placeholder for the K8s benchmark scenarios.
#
# The benchmark implementation (p2p/group/reconnect/agent scenarios with
# environment metadata and per-pod metrics) is delivered by the bench work
# package. This stub keeps the Makefile target honest: it never reports a
# benchmark result it did not measure.
#
set -euo pipefail

echo "k8s-bench.sh: the K8s benchmark scenarios are not implemented in this worktree yet." >&2
echo "Use scripts/k8s-fault.sh and scripts/k8s-ha-drill.sh for the HA evidence gates." >&2
exit 2
