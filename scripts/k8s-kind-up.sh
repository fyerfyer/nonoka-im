#!/usr/bin/env bash
#
# k8s-kind-up.sh — compatibility wrapper for the single-node quick lab.
#
# The multi-node HA lab uses scripts/k8s-up.sh (MODE=ha). This wrapper keeps
# older docs and muscle memory working and simply selects MODE=single.
#
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
exec env MODE=single "$ROOT/scripts/k8s-up.sh" "$@"
