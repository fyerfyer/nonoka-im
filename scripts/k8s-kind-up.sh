#!/usr/bin/env bash
#
# k8s-kind-up.sh — build the Nonoka IM image and run the Kubernetes app-HA lab
# on a single-node kind cluster.
#
# The script is idempotent: it reuses an existing kind cluster, namespace and
# random secrets, and only bootstraps the OpenFGA store/model when the pinned
# IDs in the lab Secret are missing or no longer exist. It never installs
# production dependencies into the chart; the single-node PostgreSQL, Redis,
# MongoDB, Kafka and OpenFGA come from deploy/k8s/lab/deps.yaml.
#
# Prerequisites: docker, kind, kubectl, helm, go and openssl in PATH.
# The Helm chart is expected at deploy/helm/nonoka-im (values-kind.yaml sets
# the kind image/NodePort defaults; the script passes the image and Service
# overrides explicitly so a stale local values file cannot break the lab).
#
# Overridable environment:
#   CLUSTER_NAME        kind cluster name                    (nonoka)
#   NAMESPACE           Kubernetes namespace                 (nonoka)
#   RELEASE             Helm release name                    (nonoka)
#   IMAGE               image built and loaded               (nonoka-im:dev)
#   IMAGE_REPOSITORY    chart image.repository override      (nonoka-im)
#   IMAGE_TAG           chart image.tag override             (dev)
#   CHART_DIR           chart path                           (deploy/helm/nonoka-im)
#   KIND_CONFIG         kind cluster config                  (deploy/k8s/kind/cluster.yaml)
#   DEPS_MANIFEST       lab dependency manifest              (deploy/k8s/lab/deps.yaml)
#   SECRET_NAME         existingSecret name                  (nonoka-im-secrets)
#   OPENFGA_LOCAL_PORT  host port for the OpenFGA bootstrap   (8080)
#   WAIT_TIMEOUT        kubectl wait timeout                 (300s)
#   HELM_TIMEOUT        helm --wait timeout                  (10m)
#   SKIP_BUILD=1        reuse the already-loaded local image
#
# Usage:
#   ./scripts/k8s-kind-up.sh
#   CLUSTER_NAME=nonoka-dev ./scripts/k8s-kind-up.sh
#   SKIP_BUILD=1 ./scripts/k8s-kind-up.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

CLUSTER_NAME="${CLUSTER_NAME:-nonoka}"
NAMESPACE="${NAMESPACE:-nonoka}"
RELEASE="${RELEASE:-nonoka}"
IMAGE="${IMAGE:-nonoka-im:dev}"
IMAGE_REPOSITORY="${IMAGE_REPOSITORY:-nonoka-im}"
IMAGE_TAG="${IMAGE_TAG:-dev}"
CHART_DIR="${CHART_DIR:-$ROOT/deploy/helm/nonoka-im}"
KIND_CONFIG="${KIND_CONFIG:-$ROOT/deploy/k8s/kind/cluster.yaml}"
DEPS_MANIFEST="${DEPS_MANIFEST:-$ROOT/deploy/k8s/lab/deps.yaml}"
SECRET_NAME="${SECRET_NAME:-nonoka-im-secrets}"
OPENFGA_LOCAL_PORT="${OPENFGA_LOCAL_PORT:-8080}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-300s}"
HELM_TIMEOUT="${HELM_TIMEOUT:-10m}"
SKIP_BUILD="${SKIP_BUILD:-0}"

OPENFGA_API_TOKEN_VALUE="nonoka-openfga-dev-key"
POSTGRES_DSN_VALUE="host=postgres user=nonoka password=nonoka dbname=nonoka port=5432 sslmode=disable"
MONGODB_URI_VALUE="mongodb://mongo:27017/nonoka_im?replicaSet=rs0"
REDIS_ADDR_VALUE="redis:6379"

OPENFGA_STORE_ID=""
OPENFGA_MODEL_ID=""
PORT_FORWARD_PID=""
PORT_FORWARD_LOG=""

info() { echo "==> $*" >&2; }
warn() { echo "WARN: $*" >&2; }
fail() { echo "ERROR: $*" >&2; exit 1; }

usage() {
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'
}

require_tool() {
  local tool="$1"
  command -v "$tool" >/dev/null 2>&1 || fail "$tool is required in PATH"
}

kube_context() {
  printf 'kind-%s' "$CLUSTER_NAME"
}

kc() {
  kubectl --context "$(kube_context)" "$@"
}

stop_port_forward() {
  if [[ -n "$PORT_FORWARD_PID" ]] && kill -0 "$PORT_FORWARD_PID" 2>/dev/null; then
    kill "$PORT_FORWARD_PID" 2>/dev/null || true
    wait "$PORT_FORWARD_PID" 2>/dev/null || true
  fi
  PORT_FORWARD_PID=""
  if [[ -n "$PORT_FORWARD_LOG" && -f "$PORT_FORWARD_LOG" ]]; then
    rm -f "$PORT_FORWARD_LOG"
  fi
  PORT_FORWARD_LOG=""
}

cleanup() {
  local rc=$?
  stop_port_forward
  exit "$rc"
}
trap cleanup EXIT INT TERM

preflight() {
  local tool
  for tool in docker kind kubectl helm go openssl curl base64 awk jq; do
    require_tool "$tool"
  done
  docker info >/dev/null 2>&1 || fail "docker daemon is not reachable; start Docker first"
  [[ -f "$ROOT/Dockerfile" ]] || fail "Dockerfile not found at $ROOT/Dockerfile"
  [[ -f "$KIND_CONFIG" ]] || fail "kind config not found: $KIND_CONFIG"
  [[ -f "$DEPS_MANIFEST" ]] || fail "lab dependency manifest not found: $DEPS_MANIFEST"
  [[ -f "$CHART_DIR/Chart.yaml" ]] || fail "Helm chart not found at $CHART_DIR/Chart.yaml (the chart is delivered by the k8s-helm change)"
  [[ -f "$CHART_DIR/values-kind.yaml" ]] || fail "values-kind.yaml not found in $CHART_DIR"

  if (( SKIP_BUILD != 0 && SKIP_BUILD != 1 )); then
    fail "SKIP_BUILD must be 0 or 1"
  fi
}

ensure_cluster() {
  if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    info "kind cluster '$CLUSTER_NAME' already exists"
  else
    info "Creating kind cluster '$CLUSTER_NAME' from $KIND_CONFIG"
    kind create cluster --name "$CLUSTER_NAME" --config "$KIND_CONFIG" --wait 120s
  fi
  kc wait --for=condition=Ready node --all --timeout="$WAIT_TIMEOUT" >/dev/null
}

build_image() {
  if (( SKIP_BUILD == 1 )); then
    info "SKIP_BUILD=1: reusing $IMAGE without rebuilding"
  else
    info "Building $IMAGE from $ROOT/Dockerfile"
    docker build -t "$IMAGE" "$ROOT"
  fi
  info "Loading $IMAGE into kind cluster '$CLUSTER_NAME'"
  kind load docker-image "$IMAGE" --name "$CLUSTER_NAME"
}

ensure_namespace() {
  info "Ensuring namespace '$NAMESPACE'"
  kc create namespace "$NAMESPACE" --dry-run=client -o yaml | kc apply -f - >/dev/null
}

apply_dependencies() {
  info "Applying single-node lab dependencies (dev/lab only, emptyDir storage)"
  # The init Job is idempotent but a completed Job is not re-run by apply. A
  # Mongo pod reschedule with emptyDir loses the replica-set config, so always
  # recreate the Job before applying the manifest.
  kc -n "$NAMESPACE" delete job mongo-rs-init --ignore-not-found >/dev/null 2>&1 || true
  kc -n "$NAMESPACE" apply -f "$DEPS_MANIFEST"
  info "Waiting for PostgreSQL, Redis, MongoDB, Kafka and OpenFGA to become available"
  kc -n "$NAMESPACE" wait --for=condition=available \
    deployment/postgres deployment/redis deployment/mongo deployment/kafka deployment/openfga \
    --timeout="$WAIT_TIMEOUT"
  info "Waiting for MongoDB replica-set initiation"
  kc -n "$NAMESPACE" wait --for=condition=complete job/mongo-rs-init --timeout="$WAIT_TIMEOUT"
}

secret_value() {
  local key="$1" encoded
  encoded="$(kc -n "$NAMESPACE" get secret "$SECRET_NAME" -o "jsonpath={.data.${key}}" 2>/dev/null || true)"
  if [[ -n "$encoded" ]]; then
    printf '%s' "$encoded" | base64 -d
  fi
}

ensure_secret() {
  local auth_jwt_secret internal_push_token agent_worker_jwt agent_secret bot_secret media_url_secret

  OPENFGA_STORE_ID="$(secret_value OPENFGA_STORE_ID)"
  OPENFGA_MODEL_ID="$(secret_value OPENFGA_MODEL_ID)"
  auth_jwt_secret="$(secret_value AUTH_JWT_SECRET)"
  internal_push_token="$(secret_value INTERNAL_PUSH_TOKEN)"
  agent_worker_jwt="$(secret_value AGENT_WORKER_JWT_SECRET)"
  agent_secret="$(secret_value AGENT_SECRET_KEY)"
  bot_secret="$(secret_value BOT_SECRET_KEY)"
  media_url_secret="$(secret_value MEDIA_URL_SECRET)"

  # Preserve generated secrets across re-runs; only generate them when absent.
  [[ -n "$auth_jwt_secret" ]] || auth_jwt_secret="$(openssl rand -hex 32)"
  [[ -n "$internal_push_token" ]] || internal_push_token="$(openssl rand -hex 32)"
  [[ -n "$agent_worker_jwt" ]] || agent_worker_jwt="$(openssl rand -hex 32)"
  [[ -n "$agent_secret" ]] || agent_secret="$(openssl rand -hex 32)"
  [[ -n "$bot_secret" ]] || bot_secret="$(openssl rand -hex 32)"
  [[ -n "$media_url_secret" ]] || media_url_secret="$(openssl rand -hex 32)"

  info "Creating/updating Secret '$SECRET_NAME' (generated values are not printed)"
  local -a secret_args=(
    --from-literal=POSTGRES_DSN="$POSTGRES_DSN_VALUE"
    --from-literal=MONGODB_URI="$MONGODB_URI_VALUE"
    --from-literal=REDIS_ADDR="$REDIS_ADDR_VALUE"
    --from-literal=AUTH_JWT_SECRET="$auth_jwt_secret"
    --from-literal=INTERNAL_PUSH_TOKEN="$internal_push_token"
    --from-literal=AGENT_WORKER_JWT_SECRET="$agent_worker_jwt"
    --from-literal=AGENT_SECRET_KEY="$agent_secret"
    --from-literal=BOT_SECRET_KEY="$bot_secret"
    --from-literal=MEDIA_URL_SECRET="$media_url_secret"
    --from-literal=OPENFGA_API_TOKEN="$OPENFGA_API_TOKEN_VALUE"
  )
  [[ -z "$OPENFGA_STORE_ID" ]] || secret_args+=(--from-literal=OPENFGA_STORE_ID="$OPENFGA_STORE_ID")
  [[ -z "$OPENFGA_MODEL_ID" ]] || secret_args+=(--from-literal=OPENFGA_MODEL_ID="$OPENFGA_MODEL_ID")

  kc -n "$NAMESPACE" create secret generic "$SECRET_NAME" \
    "${secret_args[@]}" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
}

start_openfga_port_forward() {
  PORT_FORWARD_LOG="$(mktemp "${TMPDIR:-/tmp}/nonoka-openfga-port-forward.XXXXXX")"
  info "Port-forwarding svc/openfga to 127.0.0.1:$OPENFGA_LOCAL_PORT"
  kc -n "$NAMESPACE" port-forward svc/openfga "${OPENFGA_LOCAL_PORT}:8080" >"$PORT_FORWARD_LOG" 2>&1 &
  PORT_FORWARD_PID=$!

  local i
  for (( i = 0; i < 60; i++ )); do
    if ! kill -0 "$PORT_FORWARD_PID" 2>/dev/null; then
      cat "$PORT_FORWARD_LOG" >&2 || true
      fail "OpenFGA port-forward exited; is host port $OPENFGA_LOCAL_PORT already in use? Set OPENFGA_LOCAL_PORT to a free port"
    fi
    if curl -fsS --max-time 2 "http://127.0.0.1:${OPENFGA_LOCAL_PORT}/healthz" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  cat "$PORT_FORWARD_LOG" >&2 || true
  fail "OpenFGA /healthz did not become reachable on 127.0.0.1:$OPENFGA_LOCAL_PORT"
}

openfga_request() {
  local path="$1"
  curl -fsS --max-time 10 \
    -H "Authorization: Bearer ${OPENFGA_API_TOKEN_VALUE}" \
    "http://127.0.0.1:${OPENFGA_LOCAL_PORT}${path}"
}

openfga_store_exists() {
  local store_id="$1"
  [[ -n "$store_id" ]] || return 1
  openfga_request "/stores/${store_id}" >/dev/null 2>&1
}

openfga_model_exists() {
  local store_id="$1" model_id="$2"
  [[ -n "$store_id" && -n "$model_id" ]] || return 1
  openfga_request "/stores/${store_id}/authorization-models/${model_id}" >/dev/null 2>&1
}

# cmd/authz-migrate currently builds its own OpenFGA client without the
# preshared-key credentials used by the applications. Try the CLI first (it is
# the documented path and will start working once it reads OPENFGA_API_TOKEN),
# then use the equivalent REST calls against the same model.json when the CLI
# is rejected by this lab's preshared-key server.
bootstrap_openfga_via_rest() {
  local store_id="$1" api_url="$2" store_json model_json model_id
  if [[ -z "$store_id" ]]; then
    store_json="$(curl -fsS --max-time 10 -X POST \
      -H "Authorization: Bearer ${OPENFGA_API_TOKEN_VALUE}" \
      -H "Content-Type: application/json" \
      -d '{"name":"nonoka-im"}' \
      "${api_url}/stores")" || return 1
    store_id="$(jq -r '.id // empty' <<<"$store_json")"
    [[ -n "$store_id" ]] || return 1
  fi
  model_json="$(curl -fsS --max-time 10 -X POST \
    -H "Authorization: Bearer ${OPENFGA_API_TOKEN_VALUE}" \
    -H "Content-Type: application/json" \
    --data-binary "@${ROOT}/internal/authz/model.json" \
    "${api_url}/stores/${store_id}/authorization-models")" || return 1
  model_id="$(jq -r '.authorization_model_id // empty' <<<"$model_json")"
  [[ -n "$model_id" ]] || return 1
  printf 'OPENFGA_STORE_ID=%s\nOPENFGA_MODEL_ID=%s\n' "$store_id" "$model_id"
}

bootstrap_openfga() {
  local need_bootstrap=0 existing_store="$OPENFGA_STORE_ID" existing_model="$OPENFGA_MODEL_ID"
  local api_url output

  start_openfga_port_forward
  api_url="http://127.0.0.1:${OPENFGA_LOCAL_PORT}"

  if openfga_store_exists "$existing_store"; then
    if openfga_model_exists "$existing_store" "$existing_model"; then
      info "OpenFGA store/model already exist: store=$existing_store model=$existing_model"
      stop_port_forward
      return 0
    fi
    info "OpenFGA store exists but its pinned model is missing; writing a new model into the same store"
    need_bootstrap=1
  else
    if [[ -n "$existing_store" ]]; then
      warn "pinned OpenFGA store $existing_store no longer exists (memory datastore restarted?); creating a new store"
    fi
    existing_store=""
    existing_model=""
    need_bootstrap=1
  fi

  if (( need_bootstrap == 1 )); then
    info "Bootstrapping OpenFGA model with cmd/authz-migrate"
    if ! output="$(cd "$ROOT" && \
      OPENFGA_API_URL="$api_url" \
      OPENFGA_API_TOKEN="$OPENFGA_API_TOKEN_VALUE" \
      OPENFGA_STORE_ID="$existing_store" \
      go run ./cmd/authz-migrate model 2>&1)"; then
      if grep -qiE '401|403|unauthori[sz]ed|unauthenticated' <<<"$output"; then
        warn "cmd/authz-migrate did not send the preshared key; using the OpenFGA REST API"
        if ! output="$(bootstrap_openfga_via_rest "$existing_store" "$api_url")"; then
          printf '%s\n' "$output" >&2
          fail "OpenFGA REST bootstrap failed"
        fi
      else
        printf '%s\n' "$output" >&2
        fail "authz-migrate model failed; see the error above"
      fi
    fi
    OPENFGA_STORE_ID="$(printf '%s\n' "$output" | sed -n 's/^OPENFGA_STORE_ID=//p' | tail -n 1)"
    OPENFGA_MODEL_ID="$(printf '%s\n' "$output" | sed -n 's/^OPENFGA_MODEL_ID=//p' | tail -n 1)"
    [[ -n "$OPENFGA_STORE_ID" && -n "$OPENFGA_MODEL_ID" ]] || {
      printf '%s\n' "$output" >&2
      fail "could not parse OPENFGA_STORE_ID/OPENFGA_MODEL_ID from authz-migrate output"
    }

    info "Persisting OpenFGA IDs in Secret '$SECRET_NAME'"
    kc -n "$NAMESPACE" patch secret "$SECRET_NAME" --type merge -p "$(printf \
      '{"data":{"OPENFGA_STORE_ID":"%s","OPENFGA_MODEL_ID":"%s"}}' \
      "$(printf '%s' "$OPENFGA_STORE_ID" | base64 | tr -d '\n')" \
      "$(printf '%s' "$OPENFGA_MODEL_ID" | base64 | tr -d '\n')")" >/dev/null
  fi

  stop_port_forward
}

helm_install() {
  local gateway_deployment
  info "Installing/upgrading Helm release '$RELEASE' in namespace '$NAMESPACE'"
  helm upgrade --install "$RELEASE" "$CHART_DIR" \
    --namespace "$NAMESPACE" \
    -f "$CHART_DIR/values-kind.yaml" \
    --set "existingSecret=$SECRET_NAME" \
    --set "openfga.storeId=$OPENFGA_STORE_ID" \
    --set "openfga.modelId=$OPENFGA_MODEL_ID" \
    --set "openfga.apiUrl=http://openfga:8080" \
    --set "gateway.publicUrl=ws://127.0.0.1:18000/ws" \
    --set "gateway.replicas=1" \
    --set "gateway.service.type=NodePort" \
    --set "gateway.service.nodePort=30080" \
    --set "data.kafka.brokers=kafka:9092" \
    --set "config.gateway.data.kafka.partitions=12" \
    --set "config.msgworker.data.kafka.partitions=12" \
    --set "image.repository=$IMAGE_REPOSITORY" \
    --set "image.tag=$IMAGE_TAG" \
    --set "image.pullPolicy=IfNotPresent" \
    --wait --timeout "$HELM_TIMEOUT"

  info "Waiting for the first gateway replica to be ready"
  gateway_deployment="$(kc -n "$NAMESPACE" get deployment \
    -l 'app.kubernetes.io/name=nonoka-im,app.kubernetes.io/component=gateway' \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  [[ -n "$gateway_deployment" ]] || fail "could not discover the gateway Deployment by label"
  kc -n "$NAMESPACE" wait --for=condition=available "deployment/$gateway_deployment" --timeout="$WAIT_TIMEOUT"

  info "Scaling gateway Deployment '$gateway_deployment' to 2 replicas"
  kc -n "$NAMESPACE" scale deployment "$gateway_deployment" --replicas=2
  kc -n "$NAMESPACE" rollout status deployment "$gateway_deployment" --timeout="$WAIT_TIMEOUT"
}

print_summary() {
  local gateway_url="http://127.0.0.1:18000"
  echo
  echo "Nonoka IM Kubernetes lab is ready."
  echo "  HTTP API:   $gateway_url"
  echo "  WebSocket:  ws://127.0.0.1:18000/ws"
  echo "  Health:     $gateway_url/healthz"
  echo "  Readiness:  $gateway_url/readyz"
  echo "  Namespace:  $NAMESPACE"
  echo "  Release:    $RELEASE"
  echo "  OpenFGA:    store=$OPENFGA_STORE_ID model=$OPENFGA_MODEL_ID"
  echo
  echo "Useful commands:"
  echo "  kubectl -n $NAMESPACE get pods -o wide"
  echo "  kubectl -n $NAMESPACE get svc"
  echo "  make k8s-fault-gateway"
  echo "  make k8s-fault-msgworker"
  echo "  make k8s-kind-down"
  echo
  kc -n "$NAMESPACE" get pods -o wide || true
}

main() {
  if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    usage
    exit 0
  fi
  if (( $# > 0 )); then
    fail "unknown argument '$1'; use --help"
  fi

  preflight
  ensure_cluster
  build_image
  ensure_namespace
  apply_dependencies
  ensure_secret
  bootstrap_openfga
  helm_install
  print_summary
}

main "$@"
