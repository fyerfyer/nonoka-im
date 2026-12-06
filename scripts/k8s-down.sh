#!/usr/bin/env bash
#
# k8s-down.sh — remove the Nonoka IM Kubernetes lab.
#
# By default this uninstalls the Helm release, deletes the lab namespace and
# deletes the kind cluster (which also removes Calico, metrics-server and
# Traefik). Use --keep-namespace to preserve the dependency namespace, or
# --keep-cluster to keep the nodes and addons for another Helm install.
#
# Overridable environment:
#   CLUSTER_NAME    kind cluster name        (nonoka-ha)
#   NAMESPACE       Kubernetes namespace     (nonoka)
#   RELEASE         Helm release name        (nonoka)
#   KEEP_CLUSTER=1   keep the kind cluster and addons
#   KEEP_NAMESPACE=1 keep the namespace (release is still uninstalled)
#
# Usage:
#   ./scripts/k8s-down.sh
#   ./scripts/k8s-down.sh --keep-cluster
#   ./scripts/k8s-down.sh --keep-namespace
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER_NAME="${CLUSTER_NAME:-nonoka-ha}"
NAMESPACE="${NAMESPACE:-nonoka}"
RELEASE="${RELEASE:-nonoka}"
KUBE_CONTEXT="${KUBE_CONTEXT:-kind-${CLUSTER_NAME}}"
KEEP_CLUSTER="${KEEP_CLUSTER:-0}"
KEEP_NAMESPACE="${KEEP_NAMESPACE:-0}"
export CLUSTER_NAME NAMESPACE RELEASE KUBE_CONTEXT

# shellcheck source=scripts/lib/k8s.sh
source "$ROOT/scripts/lib/k8s.sh"

info() { k8s_info "$@"; }
warn() { k8s_warn "$@"; }
fail() { k8s_fail "$@"; }

usage() {
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'
}

parse_args() {
  while (( $# > 0 )); do
    case "$1" in
      --keep-cluster) KEEP_CLUSTER=1 ;;
      --keep-namespace) KEEP_NAMESPACE=1 ;;
      -h|--help) usage; exit 0 ;;
      *) fail "unknown argument '$1'; use --help" ;;
    esac
    shift
  done
  case "$KEEP_CLUSTER" in 0|1) ;; *) fail "KEEP_CLUSTER must be 0 or 1" ;; esac
  case "$KEEP_NAMESPACE" in 0|1) ;; *) fail "KEEP_NAMESPACE must be 0 or 1" ;; esac
}

main() {
  parse_args "$@"

  require_tools kubectl kind
  if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    warn "kind cluster '$CLUSTER_NAME' does not exist; nothing to do"
    exit 0
  fi

  if command -v helm >/dev/null 2>&1; then
    if kc get namespace "$NAMESPACE" >/dev/null 2>&1; then
      info "uninstalling Helm release '$RELEASE' from namespace '$NAMESPACE'"
      helm --kube-context "$KUBE_CONTEXT" uninstall "$RELEASE" --namespace "$NAMESPACE" \
        --ignore-not-found --wait --timeout 5m || \
        warn "Helm release '$RELEASE' could not be uninstalled"
    else
      warn "namespace '$NAMESPACE' does not exist; skipping Helm uninstall"
    fi
  else
    warn "helm is not installed; deleting the namespace instead"
  fi

  if (( KEEP_NAMESPACE == 1 )); then
    info "KEEP_NAMESPACE=1: preserving namespace '$NAMESPACE'"
  elif kc get namespace "$NAMESPACE" >/dev/null 2>&1; then
    info "deleting namespace '$NAMESPACE'"
    kc delete namespace "$NAMESPACE" --ignore-not-found --wait=true --timeout=180s || \
      warn "namespace '$NAMESPACE' did not finish deleting within 180s"
  fi

  if (( KEEP_CLUSTER == 1 )); then
    info "KEEP_CLUSTER=1: preserving kind cluster '$CLUSTER_NAME' (Calico/metrics-server/Traefik remain installed)"
  else
    info "deleting kind cluster '$CLUSTER_NAME' (addons are removed with it)"
    kind delete cluster --name "$CLUSTER_NAME"
  fi

  echo "Nonoka IM Kubernetes lab teardown complete."
}

main "$@"
