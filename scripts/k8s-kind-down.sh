#!/usr/bin/env bash
#
# k8s-kind-down.sh — compatibility wrapper for scripts/k8s-down.sh.
#
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
exec "$ROOT/scripts/k8s-down.sh" "$@"
