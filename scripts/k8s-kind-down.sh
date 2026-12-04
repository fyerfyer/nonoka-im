#!/usr/bin/env bash
#
# k8s-kind-down.sh — remove the Nonoka IM kind lab.
#
# By default this uninstalls the Helm release, deletes the namespace and then
# deletes the kind cluster. Use --keep-namespace to preserve the data-only
# dependencies (emptyDir!) or --keep-cluster to stop at the namespace deletion.
#
# Overridable environment:
#   CLUSTER_NAME    kind cluster name       (nonoka)
#   NAMESPACE       Kubernetes namespace    (nonoka)
#   RELEASE         Helm release name       (nonoka)
#   KEEP_CLUSTER=1  keep the kind cluster
#   KEEP_NAMESPACE=1 keep the namespace (release is still uninstalled)
#
# Usage:
#   ./scripts/k8s-kind-down.sh
#   ./scripts/k8s-kind-down.sh --keep-cluster
#   ./scripts/k8s-kind-down.sh --keep-namespace
#
set -euo pipefail

CLUSTER_NAME="${CLUSTER_NAME:-nonoka}"
NAMESPACE="${NAMESPACE:-nonoka}"
RELEASE="${RELEASE:-nonoka}"
KEEP_CLUSTER="${KEEP_CLUSTER:-0}"
KEEP_NAMESPACE="${KEEP_NAMESPACE:-0}"

info() { echo "==> $*" >&2; }
warn() { echo "WARN: $*" >&2; }
fail() { echo "ERROR: $*" >&2; exit 1; }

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

  command -v kubectl >/dev/null 2>&1 || fail "kubectl is required in PATH"
  if ! command -v kind >/dev/null 2>&1; then
    fail "kind is required in PATH"
  fi

  if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    warn "kind cluster '$CLUSTER_NAME' does not exist"
  else
    if command -v helm >/dev/null 2>&1; then
      info "Uninstalling Helm release '$RELEASE' from namespace '$NAMESPACE'"
      if kubectl --context "kind-$CLUSTER_NAME" -n "$NAMESPACE" get namespace "$NAMESPACE" >/dev/null 2>&1; then
        helm --kube-context "kind-$CLUSTER_NAME" uninstall "$RELEASE" --namespace "$NAMESPACE" \
          --ignore-not-found --wait --timeout 5m || \
          warn "Helm release '$RELEASE' could not be uninstalled"
      else
        warn "namespace '$NAMESPACE' does not exist; skipping Helm uninstall"
      fi
    else
      warn "helm is not installed; skipping release uninstall and deleting the namespace instead"
    fi

    if (( KEEP_NAMESPACE == 1 )); then
      info "KEEP_NAMESPACE=1: preserving namespace '$NAMESPACE'"
    else
      info "Deleting namespace '$NAMESPACE'"
      kubectl --context "kind-$CLUSTER_NAME" delete namespace "$NAMESPACE" --ignore-not-found --wait=true --timeout=120s || \
        warn "namespace '$NAMESPACE' did not finish deleting within 120s"
    fi

    if (( KEEP_CLUSTER == 1 )); then
      info "KEEP_CLUSTER=1: preserving kind cluster '$CLUSTER_NAME'"
    else
      info "Deleting kind cluster '$CLUSTER_NAME'"
      kind delete cluster --name "$CLUSTER_NAME"
    fi
  fi

  echo "Nonoka IM kind lab teardown complete."
}

main "$@"
