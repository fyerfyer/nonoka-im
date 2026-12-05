#!/usr/bin/env bash
#
# k8s-up.sh — create the Nonoka IM multi-node kind HA lab (or the single-node
# quick lab) and install Calico, metrics-server, Traefik, lab dependencies,
# OpenFGA and the Helm chart.
#
# Defaults: 1 control-plane + 3 workers, Calico CNI, Traefik NodePort 30080
# mapped to host 18000, all four application components with the fake Agent
# runtime. The control-plane hosts the single-node lab dependencies (pinned
# with nonoka.io/pool=infra) and is also app-eligible.
#
# This is a developer/lab cluster only: one Docker host, no multi-AZ, no durable
# storage. It proves application-level HA behaviour, not production capacity.
#
# Overridable environment:
#   MODE=ha|single        ha = 1 control-plane + 3 workers (default ha)
#   PROFILE=im|im-bot|full  enabled app components          (full)
#   CLUSTER_NAME          kind cluster name                 (nonoka-ha)
#   NAMESPACE             Kubernetes namespace              (nonoka)
#   RELEASE               Helm release name                 (nonoka)
#   IMAGE                 app image built and loaded        (nonoka-im:dev)
#   HOST_PORT             host port for NodePort 30080      (18000)
#   OPENFGA_LOCAL_PORT    host port for OpenFGA bootstrap   (18080)
#   WAIT_TIMEOUT          kubectl wait timeout              (300s)
#   HELM_TIMEOUT          helm --wait timeout               (15m)
#   SKIP_BUILD=1          reuse the already-built local image
#   SKIP_ADDONS=1         do not install/upgrade CNI/metrics/Traefik
#   SKIP_IMAGE_LOAD=1     do not kind-load images (they must already be there)
#   KEEP_OPENFGA_FORWARD=1  leave the OpenFGA port-forward running on exit
#
# Usage:
#   ./scripts/k8s-up.sh
#   MODE=single ./scripts/k8s-up.sh
#   PROFILE=im SKIP_BUILD=1 ./scripts/k8s-up.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

MODE="${MODE:-ha}"
PROFILE="${PROFILE:-full}"
CLUSTER_NAME="${CLUSTER_NAME:-nonoka-ha}"
NAMESPACE="${NAMESPACE:-nonoka}"
RELEASE="${RELEASE:-nonoka}"
IMAGE="${IMAGE:-nonoka-im:dev}"
IMAGE_REPOSITORY="${IMAGE_REPOSITORY:-nonoka-im}"
IMAGE_TAG="${IMAGE_TAG:-dev}"
HOST_PORT="${HOST_PORT:-18000}"
OPENFGA_LOCAL_PORT="${OPENFGA_LOCAL_PORT:-18080}"
CHART_DIR="${CHART_DIR:-$ROOT/deploy/helm/nonoka-im}"
SECRET_NAME="${SECRET_NAME:-nonoka-im-secrets}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-300s}"
HELM_TIMEOUT="${HELM_TIMEOUT:-15m}"
SKIP_BUILD="${SKIP_BUILD:-0}"
SKIP_ADDONS="${SKIP_ADDONS:-0}"
SKIP_IMAGE_LOAD="${SKIP_IMAGE_LOAD:-0}"
KEEP_OPENFGA_FORWARD="${KEEP_OPENFGA_FORWARD:-0}"

KUBE_CONTEXT="kind-${CLUSTER_NAME}"
export CLUSTER_NAME NAMESPACE RELEASE KUBE_CONTEXT

# shellcheck source=scripts/lib/k8s.sh
source "$ROOT/scripts/lib/k8s.sh"

OPENFGA_API_TOKEN_VALUE="${OPENFGA_API_TOKEN_VALUE:-nonoka-openfga-dev-key}"
POSTGRES_DSN_VALUE="${POSTGRES_DSN_VALUE:-host=postgres user=nonoka password=nonoka dbname=nonoka port=5432 sslmode=disable}"
MONGODB_URI_VALUE="${MONGODB_URI_VALUE:-mongodb://mongo:27017/nonoka_im?replicaSet=rs0}"
REDIS_ADDR_VALUE="${REDIS_ADDR_VALUE:-redis:6379}"
# The lab uses the fake Agent runtime, so no provider call is made. The model
# catalog seed still requires a non-empty KeyRef value during agent config
# resolution (an app-side coupling that should eventually skip key lookup when
# AGENT_FAKE_RUNTIME is on), so the lab Secret carries a placeholder.
DEEPSEEK_API_KEY_VALUE="${DEEPSEEK_API_KEY_VALUE:-nonoka-lab-fake-provider-key}"

OPENFGA_STORE_ID=""
OPENFGA_MODEL_ID=""
PORT_FORWARD_PID=""
PORT_FORWARD_LOG=""
VALUES_FILE=""
CLUSTER_CONFIG=""
TRAEFIK_CHART_REF=""
declare -a HELM_PROFILE_ARGS=()

info() { k8s_info "$@"; }
warn() { k8s_warn "$@"; }
fail() { k8s_fail "$@"; }

usage() {
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'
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
  if (( KEEP_OPENFGA_FORWARD == 0 )); then
    stop_port_forward
  fi
  exit "$rc"
}
trap cleanup EXIT INT TERM

preflight() {
  require_tools docker kind kubectl helm go openssl curl jq base64 awk
  docker info >/dev/null 2>&1 || fail "docker daemon is not reachable; start Docker first"

  case "$MODE" in
    ha|single) ;;
    *) fail "MODE must be ha or single (got '$MODE')" ;;
  esac
  case "$PROFILE" in
    im|im-bot|full) ;;
    *) fail "PROFILE must be im, im-bot or full (got '$PROFILE')" ;;
  esac
  case "$SKIP_BUILD" in 0|1) ;; *) fail "SKIP_BUILD must be 0 or 1" ;; esac
  case "$SKIP_ADDONS" in 0|1) ;; *) fail "SKIP_ADDONS must be 0 or 1" ;; esac
  case "$SKIP_IMAGE_LOAD" in 0|1) ;; *) fail "SKIP_IMAGE_LOAD must be 0 or 1" ;; esac
  [[ "$HOST_PORT" =~ ^[0-9]+$ ]] || fail "HOST_PORT must be an integer"
  [[ "$OPENFGA_LOCAL_PORT" =~ ^[0-9]+$ ]] || fail "OPENFGA_LOCAL_PORT must be an integer"

  [[ -f "$ROOT/Dockerfile" ]] || fail "Dockerfile not found at $ROOT/Dockerfile"
  [[ -f "$CHART_DIR/Chart.yaml" ]] || fail "Helm chart not found at $CHART_DIR/Chart.yaml"

  if [[ "$MODE" == "ha" ]]; then
    CLUSTER_CONFIG="$ROOT/deploy/k8s/kind/cluster-ha.yaml"
    VALUES_FILE="$CHART_DIR/values-ha-lab.yaml"
    [[ -f "$CLUSTER_CONFIG" ]] || fail "kind config not found: $CLUSTER_CONFIG"
    [[ -f "$ROOT/deploy/k8s/lab/addons/calico.yaml" ]] || fail "Calico manifest missing"
    [[ -f "$ROOT/deploy/k8s/lab/addons/metrics-server.yaml" ]] || fail "metrics-server manifest missing"
    [[ -f "$ROOT/deploy/k8s/lab/addons/traefik-values.yaml" ]] || fail "Traefik values missing"
  else
    CLUSTER_CONFIG="$ROOT/deploy/k8s/kind/cluster.yaml"
    VALUES_FILE="$CHART_DIR/values-kind.yaml"
    [[ -f "$CLUSTER_CONFIG" ]] || fail "kind config not found: $CLUSTER_CONFIG"
  fi
  [[ -f "$VALUES_FILE" ]] || fail "Helm values not found: $VALUES_FILE"
  [[ -f "$ROOT/deploy/k8s/lab/deps.yaml" ]] || fail "lab dependency manifest missing"

  case "$PROFILE" in
    im)
      HELM_PROFILE_ARGS=(--set agentWorker.enabled=false --set botWorker.enabled=false)
      ;;
    im-bot)
      HELM_PROFILE_ARGS=(--set agentWorker.enabled=false --set botWorker.enabled=true)
      ;;
    full)
      HELM_PROFILE_ARGS=()
      ;;
  esac

  # The Traefik chart is vendored as a pinned tarball so the lab works offline
  # with the already-present traefik:v3.8.0 image.
  if [[ -f "$ROOT/deploy/k8s/lab/addons/traefik-43.1.0.tgz" ]]; then
    TRAEFIK_CHART_REF="$ROOT/deploy/k8s/lab/addons/traefik-43.1.0.tgz"
  else
    TRAEFIK_CHART_REF="traefik/traefik"
  fi
}

cluster_node_count() {
  kind get nodes --name "$CLUSTER_NAME" 2>/dev/null | wc -l | tr -d ' '
}

ensure_cluster() {
  local expected_nodes=4 actual_nodes
  [[ "$MODE" == "ha" ]] || expected_nodes=1

  if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    actual_nodes="$(cluster_node_count)"
    if [[ "$actual_nodes" != "$expected_nodes" ]]; then
      fail "kind cluster '$CLUSTER_NAME' has $actual_nodes node(s), but MODE=$MODE needs $expected_nodes. Delete it explicitly with: kind delete cluster --name $CLUSTER_NAME"
    fi
    if [[ "$MODE" == "ha" ]] && kc get daemonset -n kube-system kindnet >/dev/null 2>&1; then
      fail "kind cluster '$CLUSTER_NAME' uses the default kindnet CNI, not Calico. Delete it explicitly with: kind delete cluster --name $CLUSTER_NAME"
    fi
    info "reusing kind cluster '$CLUSTER_NAME' ($actual_nodes node(s))"
  else
    info "creating kind cluster '$CLUSTER_NAME' from $CLUSTER_CONFIG ($expected_nodes node(s))"
    if [[ "$MODE" == "ha" ]]; then
      # Nodes stay NotReady until Calico is installed, so do not ask kind to
      # wait for them.
      kind create cluster --name "$CLUSTER_NAME" --config "$CLUSTER_CONFIG" --wait 0s
    else
      kind create cluster --name "$CLUSTER_NAME" --config "$CLUSTER_CONFIG" --wait 120s
    fi
  fi
  k8s_require_context
}

remove_control_plane_taint() {
  local cp_node key
  cp_node="$(kc get nodes -l node-role.kubernetes.io/control-plane -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  if [[ -z "$cp_node" ]]; then
    warn "no control-plane node found; skipping taint removal"
    return 0
  fi
  # The CP hosts the lab dependencies and is app-eligible in this lab. Remove
  # each taint separately: a single kubectl taint call fails atomically when
  # one of the keys does not exist (kind uses control-plane, not master).
  for key in node-role.kubernetes.io/control-plane node-role.kubernetes.io/master; do
    kc taint node "$cp_node" "${key}-" --overwrite >/dev/null 2>&1 || true
  done
  if kc get node "$cp_node" -o json | jq -e '.spec.taints // [] | map(select(.key | startswith("node-role.kubernetes.io/"))) | length == 0' >/dev/null; then
    info "control-plane $cp_node is untainted and app-eligible"
  else
    warn "control-plane $cp_node still has a node-role NoSchedule taint; lab dependencies may stay Pending"
  fi
}

build_app_image() {
  if (( SKIP_BUILD == 1 )); then
    info "SKIP_BUILD=1: reusing $IMAGE"
    docker image inspect "$IMAGE" >/dev/null 2>&1 || fail "image $IMAGE does not exist; build it or unset SKIP_BUILD"
    return 0
  fi
  info "building $IMAGE (this can take a few minutes)"
  docker build -t "$IMAGE" "$ROOT"
}

preload_images() {
  (( SKIP_IMAGE_LOAD == 0 )) || { info "SKIP_IMAGE_LOAD=1: not loading images"; return 0; }
  local cp_node="${CLUSTER_NAME}-control-plane"

  local -a app_images=(
    "$IMAGE"
    nicolaka/netshoot:latest
  )
  local -a dep_images=(
    postgres:15-alpine
    redis:7-alpine
    mongo:7
    apache/kafka:3.8.1
    openfga/openfga:v1.8.0
  )
  local -a addon_images=()
  if [[ "$MODE" == "ha" ]]; then
    addon_images+=(
      calico/node:v3.30.2
      calico/cni:v3.30.2
      calico/kube-controllers:v3.30.2
      registry.cn-hangzhou.aliyuncs.com/google_containers/metrics-server:v0.8.0
      traefik:v3.8.0
    )
  else
    addon_images+=(
      registry.cn-hangzhou.aliyuncs.com/google_containers/metrics-server:v0.8.0
    )
  fi

  local image
  for image in "${app_images[@]}" "${dep_images[@]}" "${addon_images[@]}"; do
    if ! docker image inspect "$image" >/dev/null 2>&1; then
      info "pulling $image on the host"
      docker pull "$image" || fail "could not pull $image; the lab needs the image on the host to work offline"
    fi
  done

  # Dependencies are pinned to the control-plane with nonoka.io/pool=infra, so
  # only that node needs the dep images. Everything else can schedule on any
  # app-eligible node. This cuts the largest part of the kind load volume.
  info "loading dependency images into kind node $cp_node"
  kind load docker-image "${dep_images[@]}" --name "$CLUSTER_NAME" --nodes "$cp_node"
  info "loading app and addon images into kind cluster '$CLUSTER_NAME'"
  kind load docker-image "${app_images[@]}" "${addon_images[@]}" --name "$CLUSTER_NAME"
}

install_calico() {
  local calico_timeout="${CALICO_TIMEOUT:-600s}"
  info "installing Calico CNI"
  kc apply -f "$ROOT/deploy/k8s/lab/addons/calico.yaml" >/dev/null

  # A controller-manager that was restarted under image-import I/O can sit in
  # CrashLoopBackOff and stop updating DaemonSet status even though the Calico
  # pods themselves are Ready. Recover the control-plane components first.
  recover_control_plane_components

  if ! kc -n kube-system rollout status daemonset/calico-node --timeout="$calico_timeout"; then
    warn "calico-node rollout status timed out; checking the actual node/pod state"
  fi
  if ! kc -n kube-system rollout status deployment/calico-kube-controllers --timeout="$calico_timeout"; then
    warn "calico-kube-controllers rollout status timed out; checking the actual pod state"
  fi

  info "waiting for all nodes to become Ready"
  wait_nodes_ready "$calico_timeout" || fail "nodes did not become Ready"

  # Treat a fully Ready Calico pod set as success even when the DaemonSet
  # controller's status lags; otherwise a transient controller restart would
  # abort the whole lab setup.
  local deadline=$((SECONDS + 120)) calico_pods total ready
  while :; do
    calico_pods="$(kc -n kube-system get pods -l k8s-app=calico-node -o json 2>/dev/null | jq '.items | length')"
    ready="$(kc -n kube-system get pods -l k8s-app=calico-node -o json 2>/dev/null |
      jq '[.items[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length')"
    if [[ "$calico_pods" =~ ^[0-9]+$ && "$calico_pods" -ge 4 && "$ready" == "$calico_pods" ]]; then
      info "Calico is Ready on $ready/$calico_pods nodes"
      return 0
    fi
    if (( SECONDS >= deadline )); then
      kc -n kube-system get pods -l k8s-app=calico-node -o wide >&2 || true
      fail "Calico did not become Ready on all nodes ($ready/$calico_pods)"
    fi
    sleep 2
  done
}

recover_control_plane_components() {
  local component pod ready waiting
  for component in kube-controller-manager kube-scheduler; do
    pod="$(kc -n kube-system get pods -l "component=$component" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
    [[ -n "$pod" ]] || continue
    ready="$(kc -n kube-system get pod "$pod" -o jsonpath='{range .status.conditions[*]}{.type}={.status}{"\n"}{end}' 2>/dev/null |
      awk -F= '$1=="Ready" {print $2}')"
    waiting="$(kc -n kube-system get pod "$pod" -o json 2>/dev/null |
      jq -r '[.status.containerStatuses[]?.state.waiting.reason // empty] | join(",")')"
    if [[ "$ready" != "True" || "$waiting" == *CrashLoopBackOff* || "$waiting" == *Error* ]]; then
      warn "$component is not Ready (waiting=${waiting:-none}); recreating its static pod to reset backoff"
      kc -n kube-system delete pod "$pod" --wait=false >/dev/null 2>&1 || true
      local deadline=$((SECONDS + 90))
      while (( SECONDS < deadline )); do
        if kc -n kube-system wait --for=condition=Ready pod -l "component=$component" --timeout=10s >/dev/null 2>&1; then
          break
        fi
        sleep 2
      done
      if ! kc -n kube-system wait --for=condition=Ready pod -l "component=$component" --timeout=10s >/dev/null 2>&1; then
        warn "$component still not Ready; restarting kubelet on the control-plane to clear CrashLoop backoff"
        docker exec "${CLUSTER_NAME}-control-plane" systemctl restart kubelet || true
        deadline=$((SECONDS + 120))
        while (( SECONDS < deadline )); do
          if kc -n kube-system wait --for=condition=Ready pod -l "component=$component" --timeout=10s >/dev/null 2>&1; then
            break
          fi
          sleep 2
        done
      fi
      kc -n kube-system wait --for=condition=Ready pod -l "component=$component" --timeout=30s || \
        fail "$component did not become Ready"
    fi
  done
}

install_metrics_server() {
  info "installing metrics-server"
  kc apply -f "$ROOT/deploy/k8s/lab/addons/metrics-server.yaml" >/dev/null
  kc -n kube-system rollout status deployment/metrics-server --timeout="$WAIT_TIMEOUT"
  local deadline=$((SECONDS + 180)) ok=0
  while (( SECONDS < deadline )); do
    if kc wait --for=condition=Available apiservice/v1beta1.metrics.k8s.io \
      --timeout=15s >/dev/null 2>&1; then
      ok=1
      break
    fi
    sleep 3
  done
  (( ok == 1 )) || fail "metrics.k8s.io APIService did not become Available"
  deadline=$((SECONDS + 120))
  while (( SECONDS < deadline )); do
    if kc top nodes >/dev/null 2>&1; then
      info "kubectl top nodes works"
      return 0
    fi
    sleep 3
  done
  fail "kubectl top nodes still fails after metrics-server install"
}

install_traefik() {
  local -a args=(
    --kube-context "$KUBE_CONTEXT"
    upgrade --install traefik "$TRAEFIK_CHART_REF"
    --namespace traefik --create-namespace
    -f "$ROOT/deploy/k8s/lab/addons/traefik-values.yaml"
    --wait --timeout "$HELM_TIMEOUT"
  )
  if [[ "$TRAEFIK_CHART_REF" != */*.tgz ]]; then
    args+=(--version 43.1.0)
  fi
  info "installing Traefik ingress controller"
  helm "${args[@]}"
  local deployment
  deployment="$(kc -n traefik get deployment -l 'app.kubernetes.io/name=traefik' \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  [[ -n "$deployment" ]] || fail "could not discover the Traefik Deployment"
  kc -n traefik rollout status "deployment/$deployment" --timeout="$WAIT_TIMEOUT"
  kc -n traefik get service traefik -o wide >&2 || true
}

install_addons() {
  if (( SKIP_ADDONS == 1 )); then
    info "SKIP_ADDONS=1: reusing existing CNI/metrics-server/Traefik"
    return 0
  fi
  if [[ "$MODE" == "ha" ]]; then
    install_calico
  else
    info "single-node mode: kind's default CNI is used"
    wait_nodes_ready "$WAIT_TIMEOUT"
  fi
  install_metrics_server
  if [[ "$MODE" == "ha" ]]; then
    install_traefik
  fi
}

ensure_namespace() {
  info "ensuring namespace '$NAMESPACE'"
  kc create namespace "$NAMESPACE" --dry-run=client -o yaml | kc apply -f - >/dev/null
}

apply_dependencies() {
  info "applying lab dependencies (DEV/LAB ONLY: single replica, emptyDir)"
  # A completed Job is not re-run by apply. The Mongo replica-set config lives
  # in emptyDir, so recreate the init Job whenever the dependency stack is
  # reapplied.
  kcn delete job mongo-rs-init --ignore-not-found >/dev/null 2>&1 || true
  kcn apply -f "$ROOT/deploy/k8s/lab/deps.yaml" >/dev/null

  local stuck
  stuck="$(kcn get pods -l app.kubernetes.io/part-of=nonoka-im-lab -o json 2>/dev/null |
    jq -r '.items[] | select(any(.status.containerStatuses[]?; .state.waiting.reason == "ImagePullBackOff" or .state.waiting.reason == "ErrImagePull")) | .metadata.name' || true)"
  if [[ -n "$stuck" ]]; then
    info "recreating lab pods stuck on image pull: $(tr '\n' ' ' <<<"$stuck")"
    # shellcheck disable=SC2086
    kcn delete pod $stuck --wait=false >/dev/null
  fi

  info "waiting for PostgreSQL, Redis, MongoDB, Kafka and OpenFGA"
  kcn wait --for=condition=available \
    deployment/postgres deployment/redis deployment/mongo deployment/kafka deployment/openfga \
    --timeout="$WAIT_TIMEOUT"
  info "waiting for MongoDB replica-set initiation"
  wait_job_complete mongo-rs-init "$WAIT_TIMEOUT"
}

secret_value() {
  local key="$1" encoded
  encoded="$(kcn get secret "$SECRET_NAME" -o "jsonpath={.data.${key}}" 2>/dev/null || true)"
  if [[ -n "$encoded" ]]; then
    printf '%s' "$encoded" | base64 -d
  fi
}

cleanup_dirty_lab_data() {
  local pod removed
  pod="$(discover_mongo_pod 2>/dev/null || true)"
  if [[ -z "$pod" ]]; then
    warn "no MongoDB pod discovered; skipping dirty-lab cleanup"
    return 0
  fi
  info "removing duplicate agent-quota inbox/message docs from a reused lab (if any)"
  removed="$(kcn exec -i "$pod" -- mongosh nonoka_im --quiet 2>/dev/null <<'JS' | tail -n 1 | tr -d '[:space:]'
const d = db.getSiblingDB('nonoka_im');
function dedupe(name, fields) {
  const coll = d.getCollection(name);
  const group = {_id: {}, ids: {$push: '$_id'}, n: {$sum: 1}};
  for (const f of fields) group._id[f] = '$' + f;
  const groups = coll.aggregate([
    {$match: {client_msg_id: {$regex: '^agent-quota-'}}},
    {$group: group},
    {$match: {n: {$gt: 1}}}
  ]).toArray();
  let removed = 0;
  for (const g of groups) {
    g.ids.shift();
    removed += coll.deleteMany({_id: {$in: g.ids}}).deletedCount;
  }
  return removed;
}
print(
  dedupe('messages', ['topic', 'sender_id', 'client_msg_id']) +
  dedupe('inboxes', ['user_id', 'topic', 'client_msg_id']) +
  dedupe('mention_inboxes', ['user_id', 'topic', 'client_msg_id'])
);
JS
)"
  if [[ "$removed" =~ ^[0-9]+$ ]] && (( removed > 0 )); then
    warn "removed $removed duplicate lab document(s); restarting app pods so the unique IM indexes can build"
    local component deployment
    for component in gateway msgworker agent-worker bot-worker; do
      deployment="$(discover_deployment "$component" 2>/dev/null || true)"
      [[ -n "$deployment" ]] || continue
      kcn rollout restart "deployment/$deployment" >/dev/null
      kcn rollout status "deployment/$deployment" --timeout="$WAIT_TIMEOUT" || \
        warn "deployment/$deployment did not become Ready after dirty-lab cleanup"
    done
  else
    info "no duplicate agent-quota lab docs found"
  fi
}

ensure_secret() {
  local auth_jwt_secret internal_push_token agent_worker_jwt agent_secret bot_secret media_url_secret deepseek_api_key

  OPENFGA_STORE_ID="$(secret_value OPENFGA_STORE_ID)"
  OPENFGA_MODEL_ID="$(secret_value OPENFGA_MODEL_ID)"
  auth_jwt_secret="$(secret_value AUTH_JWT_SECRET)"
  internal_push_token="$(secret_value INTERNAL_PUSH_TOKEN)"
  agent_worker_jwt="$(secret_value AGENT_WORKER_JWT_SECRET)"
  agent_secret="$(secret_value AGENT_SECRET_KEY)"
  bot_secret="$(secret_value BOT_SECRET_KEY)"
  media_url_secret="$(secret_value MEDIA_URL_SECRET)"
  deepseek_api_key="$(secret_value DEEPSEEK_API_KEY)"

  [[ -n "$auth_jwt_secret" ]] || auth_jwt_secret="$(openssl rand -hex 32)"
  [[ -n "$internal_push_token" ]] || internal_push_token="$(openssl rand -hex 32)"
  [[ -n "$agent_worker_jwt" ]] || agent_worker_jwt="$(openssl rand -hex 32)"
  [[ -n "$agent_secret" ]] || agent_secret="$(openssl rand -hex 32)"
  [[ -n "$bot_secret" ]] || bot_secret="$(openssl rand -hex 32)"
  [[ -n "$media_url_secret" ]] || media_url_secret="$(openssl rand -hex 32)"
  [[ -n "$deepseek_api_key" ]] || deepseek_api_key="$DEEPSEEK_API_KEY_VALUE"

  info "creating/updating Secret '$SECRET_NAME' (values are not printed)"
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
    --from-literal=DEEPSEEK_API_KEY="$deepseek_api_key"
    --from-literal=OPENFGA_API_TOKEN="$OPENFGA_API_TOKEN_VALUE"
  )
  [[ -z "$OPENFGA_STORE_ID" ]] || secret_args+=(--from-literal=OPENFGA_STORE_ID="$OPENFGA_STORE_ID")
  [[ -z "$OPENFGA_MODEL_ID" ]] || secret_args+=(--from-literal=OPENFGA_MODEL_ID="$OPENFGA_MODEL_ID")

  kcn create secret generic "$SECRET_NAME" "${secret_args[@]}" \
    --dry-run=client -o yaml | kcn apply -f - >/dev/null
}

start_openfga_port_forward() {
  PORT_FORWARD_LOG="$(mktemp "${TMPDIR:-/tmp}/nonoka-openfga-port-forward.XXXXXX")"
  info "port-forwarding svc/openfga to 127.0.0.1:$OPENFGA_LOCAL_PORT"
  kcn port-forward svc/openfga "${OPENFGA_LOCAL_PORT}:8080" >"$PORT_FORWARD_LOG" 2>&1 &
  PORT_FORWARD_PID=$!

  local i
  for (( i = 0; i < 60; i++ )); do
    if ! kill -0 "$PORT_FORWARD_PID" 2>/dev/null; then
      cat "$PORT_FORWARD_LOG" >&2 || true
      fail "OpenFGA port-forward exited; is host port $OPENFGA_LOCAL_PORT already in use?"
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

bootstrap_openfga() {
  local existing_store="$OPENFGA_STORE_ID" existing_model="$OPENFGA_MODEL_ID"
  local api_url output

  start_openfga_port_forward
  api_url="http://127.0.0.1:${OPENFGA_LOCAL_PORT}"

  if openfga_store_exists "$existing_store" && openfga_model_exists "$existing_store" "$existing_model"; then
    info "OpenFGA store/model already exist: store=$existing_store model=$existing_model"
    stop_port_forward
    return 0
  fi
  if openfga_store_exists "$existing_store"; then
    warn "pinned OpenFGA store exists but its model is missing; writing a new model into the same store"
  else
    if [[ -n "$existing_store" ]]; then
      warn "pinned OpenFGA store $existing_store no longer exists; creating a new store"
    fi
    existing_store=""
    existing_model=""
  fi

  info "bootstrapping the OpenFGA model with cmd/authz-migrate"
  if ! output="$(cd "$ROOT" && \
    OPENFGA_API_URL="$api_url" \
    OPENFGA_API_TOKEN="$OPENFGA_API_TOKEN_VALUE" \
    OPENFGA_STORE_ID="$existing_store" \
    go run ./cmd/authz-migrate model 2>&1)"; then
    printf '%s\n' "$output" >&2
    fail "authz-migrate model failed"
  fi
  OPENFGA_STORE_ID="$(printf '%s\n' "$output" | sed -n 's/^OPENFGA_STORE_ID=//p' | tail -n 1)"
  OPENFGA_MODEL_ID="$(printf '%s\n' "$output" | sed -n 's/^OPENFGA_MODEL_ID=//p' | tail -n 1)"
  [[ -n "$OPENFGA_STORE_ID" && -n "$OPENFGA_MODEL_ID" ]] || {
    printf '%s\n' "$output" >&2
    fail "could not parse OPENFGA_STORE_ID/OPENFGA_MODEL_ID"
  }

  info "persisting OpenFGA IDs in Secret '$SECRET_NAME'"
  kcn patch secret "$SECRET_NAME" --type merge -p "$(printf \
    '{"data":{"OPENFGA_STORE_ID":"%s","OPENFGA_MODEL_ID":"%s"}}' \
    "$(printf '%s' "$OPENFGA_STORE_ID" | base64 | tr -d '\n')" \
    "$(printf '%s' "$OPENFGA_MODEL_ID" | base64 | tr -d '\n')")" >/dev/null
  stop_port_forward
}

helm_install() {
  info "installing/upgrading Helm release '$RELEASE' (profile=$PROFILE mode=$MODE)"
  helm --kube-context "$KUBE_CONTEXT" upgrade --install "$RELEASE" "$CHART_DIR" \
    --namespace "$NAMESPACE" --create-namespace \
    -f "$VALUES_FILE" \
    "${HELM_PROFILE_ARGS[@]}" \
    --set "existingSecret=$SECRET_NAME" \
    --set-string "openfga.storeId=$OPENFGA_STORE_ID" \
    --set-string "openfga.modelId=$OPENFGA_MODEL_ID" \
    --set "openfga.apiUrl=http://openfga:8080" \
    --set "image.repository=$IMAGE_REPOSITORY" \
    --set "image.tag=$IMAGE_TAG" \
    --set "image.pullPolicy=IfNotPresent" \
    --set "gateway.publicUrl=ws://127.0.0.1:${HOST_PORT}/ws" \
    --wait --timeout "$HELM_TIMEOUT"
}

wait_for_app_deployments() {
  local deadline=$((SECONDS + 300)) names name
  while :; do
    names="$(kcn get deployment -l 'app.kubernetes.io/name=nonoka-im' \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null || true)"
    if [[ -n "$names" ]]; then
      local all_ready=1
      while IFS= read -r name; do
        [[ -n "$name" ]] || continue
        local desired available
        desired="$(kcn get deployment "$name" -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 0)"
        available="$(kcn get deployment "$name" -o jsonpath='{.status.availableReplicas}' 2>/dev/null || echo 0)"
        if [[ "$(num_or_zero "$available")" -lt "$(num_or_zero "$desired")" ]]; then
          all_ready=0
          break
        fi
      done <<<"$names"
      if (( all_ready == 1 )); then
        return 0
      fi
    fi
    if (( SECONDS >= deadline )); then
      kcn get pods -o wide >&2 || true
      fail "application Deployments did not become available"
    fi
    sleep 3
  done
}

verify_manifests() {
  local expected_pdb expected_hpa expected_netpol
  case "$PROFILE" in
    im) expected_pdb=2; expected_hpa=2; expected_netpol=3 ;;
    im-bot) expected_pdb=3; expected_hpa=2; expected_netpol=4 ;;
    full) expected_pdb=4; expected_hpa=2; expected_netpol=5 ;;
  esac
  local pdb_count hpa_count ingress_count netpol_count
  pdb_count="$(kcn get pdb -l 'app.kubernetes.io/name=nonoka-im' --no-headers 2>/dev/null | wc -l | tr -d ' ')"
  hpa_count="$(kcn get hpa -l 'app.kubernetes.io/name=nonoka-im' --no-headers 2>/dev/null | wc -l | tr -d ' ')"
  ingress_count="$(kcn get ingress -l 'app.kubernetes.io/name=nonoka-im' --no-headers 2>/dev/null | wc -l | tr -d ' ')"
  netpol_count="$(kcn get networkpolicy -l 'app.kubernetes.io/name=nonoka-im' --no-headers 2>/dev/null | wc -l | tr -d ' ')"
  info "rendered resources: pdb=$pdb_count hpa=$hpa_count ingress=$ingress_count networkpolicy=$netpol_count"
  (( pdb_count >= expected_pdb )) || fail "expected at least $expected_pdb PodDisruptionBudgets, found $pdb_count"
  (( hpa_count >= expected_hpa )) || fail "expected at least $expected_hpa HPAs, found $hpa_count"
  if [[ "$MODE" == "ha" ]]; then
    (( ingress_count >= 1 )) || fail "expected a gateway Ingress, found none"
  fi
  (( netpol_count >= expected_netpol )) || fail "expected at least $expected_netpol NetworkPolicies, found $netpol_count"
}

wait_for_gateway() {
  local deadline=$((SECONDS + 180))
  while :; do
    if curl -fsS --max-time 5 "http://127.0.0.1:${HOST_PORT}/healthz" >/dev/null 2>&1 &&
      curl -fsS --max-time 5 "http://127.0.0.1:${HOST_PORT}/readyz" >/dev/null 2>&1; then
      info "gateway is reachable at http://127.0.0.1:${HOST_PORT}"
      return 0
    fi
    if (( SECONDS >= deadline )); then
      fail "gateway health/readiness did not become reachable on 127.0.0.1:${HOST_PORT}"
    fi
    sleep 3
  done
}

print_summary() {
  local url="http://127.0.0.1:${HOST_PORT}"
  echo
  echo "Nonoka IM Kubernetes HA lab is ready."
  echo "  Mode/profile: $MODE/$PROFILE"
  echo "  HTTP API:     $url"
  echo "  WebSocket:    ws://127.0.0.1:${HOST_PORT}/ws"
  echo "  Health:       $url/healthz"
  echo "  Readiness:    $url/readyz"
  echo "  Namespace:    $NAMESPACE"
  echo "  Release:      $RELEASE"
  echo "  OpenFGA:      store=$OPENFGA_STORE_ID model=$OPENFGA_MODEL_ID"
  echo
  echo "Nodes:"
  kc get nodes -o wide || true
  echo
  echo "Pods:"
  kcn get pods -o wide || true
  echo
  echo "Services:"
  kcn get services || true
  echo
  echo "PDB:"
  kcn get pdb -o wide || true
  echo
  echo "HPA:"
  kcn get hpa -o wide || true
  echo
  echo "Next:"
  echo "  make k8s-fault-gateway"
  echo "  make k8s-fault-msgworker"
  echo "  make k8s-fault-agent"
  echo "  make k8s-drill-pdb"
  echo "  make k8s-ha-drill"
  echo "  make k8s-down"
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
  remove_control_plane_taint
  build_app_image
  preload_images
  install_addons
  ensure_namespace
  apply_dependencies
  cleanup_dirty_lab_data
  ensure_secret
  bootstrap_openfga
  helm_install
  wait_for_app_deployments
  verify_manifests
  wait_for_gateway
  print_summary
}

main "$@"
