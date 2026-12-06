#!/usr/bin/env bash
#
# k8s-chart-test.sh — lint and render every nonoka-im Helm profile, then assert
# component toggles, port wiring, HPA/PDB semantics, NetworkPolicy rules,
# agent-events topic consistency, migration env ordering, ServiceAccount
# annotations and migration TTL semantics.
#
# Requires only Helm. It does not need a Kubernetes cluster, Docker or kind.

set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
CHART=${K8S_CHART:-deploy/helm/nonoka-im}
HELM=${HELM:-helm}
RELEASE=chart-test
NAMESPACE=nonoka
PREFIX="${RELEASE}-nonoka-im"

case "$CHART" in
  /*) ;;
  *) CHART="$ROOT_DIR/$CHART" ;;
esac

if ! command -v "$HELM" >/dev/null 2>&1; then
  echo "error: $HELM not found in PATH; install Helm v3 or newer" >&2
  exit 1
fi
if [ ! -f "$CHART/Chart.yaml" ]; then
  echo "error: Helm chart not found at $CHART" >&2
  exit 1
fi

TMP_DIR=$(mktemp -d "${TMPDIR:-/tmp}/nonoka-chart-test.XXXXXX")
trap 'rm -rf "$TMP_DIR"' EXIT

PASS=0
FAIL=0

pass() {
  PASS=$((PASS + 1))
}

fail() {
  echo "FAIL: $*" >&2
  FAIL=$((FAIL + 1))
}

render() {
  "$HELM" template "$RELEASE" "$CHART" --namespace "$NAMESPACE" "$@"
}

render_ok() {
  local name=$1
  shift
  local out="$TMP_DIR/$name.yaml"
  if ! render "$@" >"$out" 2>"$out.err"; then
    echo "FAIL: expected successful render: $name" >&2
    cat "$out.err" >&2
    exit 1
  fi
  pass
}

render_fail() {
  local name=$1
  local pattern=$2
  shift 2
  local out="$TMP_DIR/$name"
  if render "$@" >"$out.yaml" 2>"$out.err"; then
    fail "expected render failure: $name"
    return
  fi
  if [ -n "$pattern" ] && ! grep -Fq -- "$pattern" "$out.err"; then
    fail "$name failed without expected message '$pattern'"
    sed -n '1,6p' "$out.err" >&2
    return
  fi
  pass
}

assert_contains() {
  local file=$1
  local needle=$2
  local label=$3
  if grep -Fq -- "$needle" "$file"; then
    pass
  else
    fail "$label (missing '$needle' in $(basename "$file"))"
  fi
}

assert_not_contains() {
  local file=$1
  local needle=$2
  local label=$3
  if grep -Fq -- "$needle" "$file"; then
    fail "$label (unexpected '$needle' in $(basename "$file"))"
  else
    pass
  fi
}

assert_count() {
  local file=$1
  local pattern=$2
  local expected=$3
  local label=$4
  local actual
  actual=$(grep -Ec "$pattern" "$file" || true)
  if [ "$actual" -eq "$expected" ]; then
    pass
  else
    fail "$label (expected $expected, got $actual)"
  fi
}

assert_nonempty() {
  local file=$1
  local label=$2
  if [ -s "$file" ]; then
    pass
  else
    fail "$label (empty document)"
  fi
}

# extract_doc <rendered.yaml> <kind> <metadata.name> [output]
extract_doc() {
  local file=$1
  local want_kind=$2
  local want_name=$3
  local output=${4:-/dev/stdout}
  awk -v want_kind="$want_kind" -v want_name="$want_name" '
    /^---[[:space:]]*$/ {
      if (in_doc) { printf "%s", buf; exit }
      buf = ""; seen_kind = 0; in_doc = 0; next
    }
    {
      buf = buf $0 "\n"
      if ($0 == "kind: " want_kind) seen_kind = 1
      if (seen_kind && $0 == "  name: " want_name) in_doc = 1
    }
    END { if (in_doc) printf "%s", buf }
  ' "$file" >"$output"
}

line_of() {
  local file=$1
  local needle=$2
  grep -n -F -- "$needle" "$file" | head -n1 | cut -d: -f1 || true
}

echo "==> chart: $CHART"
echo "==> helm:  $($HELM version --short)"

lint_ok() {
  local label=$1
  shift
  if "$HELM" lint "$CHART" "$@" >"$TMP_DIR/lint.out" 2>"$TMP_DIR/lint.err"; then
    pass
  else
    fail "helm lint failed for $label"
    cat "$TMP_DIR/lint.err" >&2
  fi
}

lint_ok defaults
for profile in values-im values-im-bot values-im-ha values-im-bot-ha values-full values-ha values-ha-lab values-kind; do
  lint_ok "$profile" -f "$CHART/$profile.yaml"
done
lint_ok values-ha-nginx -f "$CHART/values-ha.yaml" -f "$CHART/values-ha-nginx.yaml"

echo "==> rendering profiles"
render_ok defaults
for profile in values-im values-im-bot values-im-ha values-im-bot-ha values-full values-ha values-ha-lab values-kind; do
  render_ok "$profile" -f "$CHART/$profile.yaml"
done
render_ok values-ha-nginx -f "$CHART/values-ha.yaml" -f "$CHART/values-ha-nginx.yaml"

# Component toggles and expected object counts.
assert_count "$TMP_DIR/defaults.yaml" '^kind: Deployment$' 2 "default profile renders gateway+msgworker Deployments"
assert_count "$TMP_DIR/values-im.yaml" '^kind: Deployment$' 2 "values-im renders two Deployments"
assert_count "$TMP_DIR/values-im-bot.yaml" '^kind: Deployment$' 3 "values-im-bot renders three Deployments"
assert_count "$TMP_DIR/values-im-ha.yaml" '^kind: Deployment$' 2 "values-im-ha renders two Deployments"
assert_count "$TMP_DIR/values-im-bot-ha.yaml" '^kind: Deployment$' 3 "values-im-bot-ha renders three Deployments"
assert_count "$TMP_DIR/values-full.yaml" '^kind: Deployment$' 4 "values-full renders four Deployments"
assert_count "$TMP_DIR/values-ha.yaml" '^kind: Deployment$' 4 "values-ha renders four Deployments"
assert_count "$TMP_DIR/values-ha-lab.yaml" '^kind: Deployment$' 4 "values-ha-lab renders four Deployments"
assert_count "$TMP_DIR/values-kind.yaml" '^kind: Deployment$' 4 "values-kind renders four Deployments"

# pprof is production-gated by default and explicitly lab-enabled (still
# token-protected) for the kind profiles used by the benchmark.
assert_contains "$TMP_DIR/defaults.yaml" 'name: OBSERVABILITY_PPROF_DISABLED' \
  "default profile keeps pprof disabled"
assert_contains "$TMP_DIR/values-full.yaml" 'name: OBSERVABILITY_PPROF_DISABLED' \
  "values-full keeps pprof disabled"
assert_not_contains "$TMP_DIR/values-ha-lab.yaml" 'OBSERVABILITY_PPROF_DISABLED' \
  "values-ha-lab enables token-protected pprof"
assert_not_contains "$TMP_DIR/values-kind.yaml" 'OBSERVABILITY_PPROF_DISABLED' \
  "values-kind enables token-protected pprof"
assert_contains "$CHART/values-ha-lab.yaml" 'pprofDisabled: false' \
  "values-ha-lab documents pprof enablement"
assert_contains "$CHART/values-kind.yaml" 'pprofDisabled: false' \
  "values-kind documents pprof enablement"

assert_count "$TMP_DIR/defaults.yaml" '^kind: Service$' 3 "default renders gateway, gateway-grpc and msgworker Services"
assert_count "$TMP_DIR/values-im.yaml" '^kind: Service$' 3 "values-im renders three Services"
assert_count "$TMP_DIR/values-im-bot.yaml" '^kind: Service$' 4 "values-im-bot renders four Services"
assert_count "$TMP_DIR/values-im-ha.yaml" '^kind: Service$' 3 "values-im-ha renders gateway, gateway-grpc and msgworker Services"
assert_count "$TMP_DIR/values-im-bot-ha.yaml" '^kind: Service$' 4 "values-im-bot-ha renders four Services"
assert_count "$TMP_DIR/values-full.yaml" '^kind: Service$' 5 "values-full renders five Services"
assert_count "$TMP_DIR/values-ha.yaml" '^kind: Service$' 5 "values-ha renders five Services"

assert_count "$TMP_DIR/values-im.yaml" '^kind: Job$' 1 "values-im renders the migration Job"
assert_count "$TMP_DIR/values-im-ha.yaml" '^kind: Job$' 1 "values-im-ha renders the migration Job"
assert_count "$TMP_DIR/values-im-bot-ha.yaml" '^kind: Job$' 1 "values-im-bot-ha renders the migration Job"
assert_count "$TMP_DIR/values-full.yaml" '^kind: Job$' 1 "values-full renders the migration Job"

assert_count "$TMP_DIR/values-im-ha.yaml" '^kind: PodDisruptionBudget$' 2 "values-im-ha renders two PDBs"
assert_count "$TMP_DIR/values-im-ha.yaml" '^kind: HorizontalPodAutoscaler$' 2 "values-im-ha renders two HPAs"
assert_count "$TMP_DIR/values-im-ha.yaml" '^kind: NetworkPolicy$' 3 "values-im-ha renders gateway, msgworker and migrate policies"
assert_count "$TMP_DIR/values-im-bot-ha.yaml" '^kind: PodDisruptionBudget$' 3 "values-im-bot-ha renders three PDBs"
assert_count "$TMP_DIR/values-im-bot-ha.yaml" '^kind: HorizontalPodAutoscaler$' 3 "values-im-bot-ha renders three HPAs"
assert_count "$TMP_DIR/values-im-bot-ha.yaml" '^kind: NetworkPolicy$' 4 "values-im-bot-ha renders three component policies plus migrate"
assert_count "$TMP_DIR/values-im-ha.yaml" '^kind: Ingress$' 1 "values-im-ha renders the gateway Ingress"
assert_count "$TMP_DIR/values-im-bot-ha.yaml" '^kind: Ingress$' 1 "values-im-bot-ha renders the gateway Ingress"

assert_not_contains "$TMP_DIR/values-im.yaml" "name: $PREFIX-agent-worker" "values-im has no agent-worker object"
assert_not_contains "$TMP_DIR/values-im.yaml" "name: $PREFIX-bot-worker" "values-im has no bot-worker object"
assert_not_contains "$TMP_DIR/values-im-bot.yaml" "name: $PREFIX-agent-worker" "values-im-bot has no agent-worker object"
assert_contains "$TMP_DIR/values-im-bot.yaml" "name: $PREFIX-bot-worker" "values-im-bot renders the bot-worker"
assert_not_contains "$TMP_DIR/values-im-ha.yaml" "name: $PREFIX-agent-worker" "values-im-ha has no agent-worker object"
assert_not_contains "$TMP_DIR/values-im-ha.yaml" "name: $PREFIX-bot-worker" "values-im-ha has no bot-worker object"
assert_not_contains "$TMP_DIR/values-im-bot-ha.yaml" "name: $PREFIX-agent-worker" "values-im-bot-ha has no agent-worker object"
assert_contains "$TMP_DIR/values-im-bot-ha.yaml" "name: $PREFIX-bot-worker" "values-im-bot-ha renders the bot-worker"

# Disabled components must not leave PDB/HPA/NetworkPolicy/ServiceMonitor
# objects behind even if their per-component toggles are set.
render_ok disabled-resources \
  -f "$CHART/values-im.yaml" \
  --set agentWorker.pdb.enabled=true \
  --set agentWorker.hpa.enabled=true \
  --set botWorker.pdb.enabled=true \
  --set botWorker.hpa.enabled=true
assert_count "$TMP_DIR/disabled-resources.yaml" '^kind: Deployment$' 2 "disabled workers keep two Deployments"
assert_count "$TMP_DIR/disabled-resources.yaml" '^kind: PodDisruptionBudget$' 0 "disabled workers render no PDB"
assert_count "$TMP_DIR/disabled-resources.yaml" '^kind: HorizontalPodAutoscaler$' 0 "disabled workers render no HPA"
assert_not_contains "$TMP_DIR/disabled-resources.yaml" "name: $PREFIX-agent-worker" "disabled agent-worker has no dangling object"
assert_not_contains "$TMP_DIR/disabled-resources.yaml" "name: $PREFIX-bot-worker" "disabled bot-worker has no dangling object"

# Port wiring: ConfigMap addresses follow gateway.ports, while IM_HTTP_URL
# follows gateway.service.port.
render_ok custom-ports \
  --set gateway.ports.http=18000 \
  --set gateway.ports.grpc=19002 \
  --set gateway.service.port=18080 \
  --set agentWorker.enabled=true \
  --set botWorker.enabled=true
assert_contains "$TMP_DIR/custom-ports.yaml" 'addr: 0.0.0.0:18000' "gateway ConfigMap follows gateway.ports.http"
assert_contains "$TMP_DIR/custom-ports.yaml" 'addr: 0.0.0.0:19002' "gateway ConfigMap follows gateway.ports.grpc"
assert_contains "$TMP_DIR/custom-ports.yaml" "value: \"http://$PREFIX-gateway:18080\"" "agentWorker.imHttpUrl uses gateway.service.port"
assert_contains "$TMP_DIR/custom-ports.yaml" 'containerPort: 18000' "gateway container uses the custom HTTP port"
assert_contains "$TMP_DIR/custom-ports.yaml" 'containerPort: 19002' "gateway container uses the custom gRPC port"

render_ok config-override --set config.gateway.server.http.addr=127.0.0.1:9999
assert_contains "$TMP_DIR/config-override.yaml" 'addr: 127.0.0.1:9999' "explicit config.gateway server addr overrides the port-derived address"

# HPA/PDB semantics.
render_ok hpa-pdb --set gateway.pdb.enabled=true --set gateway.replicas=1 --set gateway.hpa.enabled=true --set gateway.hpa.minReplicas=2 --set gateway.hpa.maxReplicas=4
extract_doc "$TMP_DIR/hpa-pdb.yaml" Deployment "$PREFIX-gateway" "$TMP_DIR/gateway-hpa-deploy.yaml"
extract_doc "$TMP_DIR/hpa-pdb.yaml" PodDisruptionBudget "$PREFIX-gateway" "$TMP_DIR/gateway-hpa-pdb.yaml"
assert_nonempty "$TMP_DIR/gateway-hpa-deploy.yaml" "gateway Deployment rendered for HPA edge case"
assert_nonempty "$TMP_DIR/gateway-hpa-pdb.yaml" "PDB renders when HPA minReplicas > 1 even if replicas=1"
assert_contains "$TMP_DIR/gateway-hpa-deploy.yaml" 'replicas: 2' "HPA floor drives Deployment replicas"
assert_contains "$TMP_DIR/gateway-hpa-pdb.yaml" 'name: '"$PREFIX"'-gateway' "PDB targets the gateway"

render_fail pdb-too-small "requires effective replicas > 1" --set gateway.pdb.enabled=true --set gateway.replicas=1
render_fail hpa-range "must be greater than or equal to minReplicas" --set gateway.hpa.enabled=true --set gateway.hpa.minReplicas=4 --set gateway.hpa.maxReplicas=2

# gRPC Service is required by msgworker/agent-worker.
render_fail grpc-required "gateway.grpcService.enabled=false is not supported" --set gateway.grpcService.enabled=false
render_ok grpc-optional --set gateway.grpcService.enabled=false --set msgworker.enabled=false
assert_not_contains "$TMP_DIR/grpc-optional.yaml" "$PREFIX-gateway-grpc" "gateway-only release can omit the gRPC Service"
render_ok grpc-publish --set networkPolicy.enabled=true
extract_doc "$TMP_DIR/grpc-publish.yaml" Service "$PREFIX-gateway-grpc" "$TMP_DIR/gateway-grpc-service.yaml"
assert_contains "$TMP_DIR/gateway-grpc-service.yaml" 'publishNotReadyAddresses: true' "headless gateway-grpc Service publishes not-ready addresses"

# Ingress: nginx annotations only for nginx, hostless rules supported.
render_ok ingress-nginx --set gateway.ingress.enabled=true --set gateway.ingress.className=nginx --set gateway.publicUrl=wss://im.example.com/ws
assert_contains "$TMP_DIR/ingress-nginx.yaml" 'nginx.ingress.kubernetes.io/proxy-read-timeout' "nginx class gets WebSocket annotations"

cat >"$TMP_DIR/hostless-values.yaml" <<'EOF'
gateway:
  ingress:
    enabled: true
    className: traefik
    annotations:
      traefik.ingress.kubernetes.io/router.entrypoints: web
    hosts:
      - host: ""
        paths:
          - path: /
            pathType: Prefix
  publicUrl: ws://127.0.0.1:18000/ws
EOF
render_ok ingress-hostless -f "$TMP_DIR/hostless-values.yaml"
extract_doc "$TMP_DIR/ingress-hostless.yaml" Ingress "$PREFIX-gateway" "$TMP_DIR/ingress-hostless-doc.yaml"
assert_nonempty "$TMP_DIR/ingress-hostless-doc.yaml" "hostless Ingress renders"
assert_contains "$TMP_DIR/ingress-hostless-doc.yaml" 'ingressClassName: "traefik"' "hostless Ingress keeps the Traefik class"
assert_not_contains "$TMP_DIR/ingress-hostless-doc.yaml" 'nginx.ingress.kubernetes.io' "non-nginx class gets no nginx annotations"
assert_not_contains "$TMP_DIR/ingress-hostless-doc.yaml" 'host:' "hostless Ingress has no host field"
assert_contains "$TMP_DIR/ingress-hostless.yaml" 'value: "ws://127.0.0.1:18000/ws"' "hostless Ingress uses gateway.publicUrl"

cat >"$TMP_DIR/hostless-no-url.yaml" <<'EOF'
gateway:
  ingress:
    enabled: true
    className: traefik
    hosts:
      - host: ""
        paths:
          - path: /
            pathType: Prefix
EOF
render_fail ingress-hostless-no-url "gateway.publicUrl" -f "$TMP_DIR/hostless-no-url.yaml"

# ServiceMonitor coverage, including namespaceSelector.
render_ok servicemonitor --set metrics.serviceMonitor.enabled=true --set metrics.serviceMonitor.namespaceSelector.matchNames[0]=monitoring
assert_count "$TMP_DIR/servicemonitor.yaml" '^kind: ServiceMonitor$' 2 "default profile renders two ServiceMonitors"
extract_doc "$TMP_DIR/servicemonitor.yaml" ServiceMonitor "$PREFIX-gateway" "$TMP_DIR/gateway-sm.yaml"
assert_contains "$TMP_DIR/gateway-sm.yaml" 'port: http' "gateway ServiceMonitor scrapes the HTTP port"
assert_contains "$TMP_DIR/gateway-sm.yaml" 'namespaceSelector:' "ServiceMonitor namespaceSelector is rendered"
assert_contains "$TMP_DIR/gateway-sm.yaml" 'matchNames:' "ServiceMonitor namespaceSelector matchNames is rendered"
render_ok servicemonitor-full -f "$CHART/values-full.yaml" --set metrics.serviceMonitor.enabled=true
assert_count "$TMP_DIR/servicemonitor-full.yaml" '^kind: ServiceMonitor$' 4 "full profile renders four ServiceMonitors"

# ServiceAccount annotations: commonAnnotations and serviceAccount.annotations
# merge onto the shared ServiceAccount.
render_ok serviceaccount-annotations \
  --set commonAnnotations.team=platform \
  --set serviceAccount.annotations.owner=infra
extract_doc "$TMP_DIR/serviceaccount-annotations.yaml" ServiceAccount "$PREFIX" "$TMP_DIR/serviceaccount.yaml"
assert_nonempty "$TMP_DIR/serviceaccount.yaml" "ServiceAccount renders for the annotation test"
assert_contains "$TMP_DIR/serviceaccount.yaml" 'owner: infra' "serviceAccount.annotations renders on the ServiceAccount"
assert_contains "$TMP_DIR/serviceaccount.yaml" 'team: platform' "commonAnnotations still renders on the ServiceAccount"

# NetworkPolicy: probe/public rules, split namespaces, extended data ports and
# the migration policy.
render_ok networkpolicy \
  --set networkPolicy.enabled=true \
  --set networkPolicy.probeCIDRs[0]=10.0.0.0/8 \
  --set networkPolicy.gatewayPublicCIDRs[0]=203.0.113.0/24 \
  --set networkPolicy.ingressNamespace=callers \
  --set networkPolicy.egress.appNamespace=data \
  --set networkPolicy.egress.dataCIDRs[0]=10.1.0.0/16 \
  --set gateway.service.type=NodePort \
  --set gateway.service.nodePort=30080
assert_count "$TMP_DIR/networkpolicy.yaml" '^kind: NetworkPolicy$' 3 "disabled workers render only gateway, msgworker and migrate policies"
assert_contains "$TMP_DIR/networkpolicy.yaml" 'cidr: "10.0.0.0/8"' "probeCIDR ingress rule is rendered"
assert_contains "$TMP_DIR/networkpolicy.yaml" 'cidr: "203.0.113.0/24"' "gatewayPublicCIDR ingress rule is rendered"
assert_contains "$TMP_DIR/networkpolicy.yaml" 'kubernetes.io/metadata.name: "callers"' "ingress rules use networkPolicy.ingressNamespace"
assert_contains "$TMP_DIR/networkpolicy.yaml" 'kubernetes.io/metadata.name: "data"' "egress rules use networkPolicy.egress.appNamespace"
for port in 26379 16379 4317 4318 7700; do
  assert_contains "$TMP_DIR/networkpolicy.yaml" "port: $port" "extended dataPort $port is rendered"
done
extract_doc "$TMP_DIR/networkpolicy.yaml" NetworkPolicy "$PREFIX-migrate" "$TMP_DIR/migrate-netpol.yaml"
assert_nonempty "$TMP_DIR/migrate-netpol.yaml" "migration NetworkPolicy renders"
assert_contains "$TMP_DIR/migrate-netpol.yaml" 'app.kubernetes.io/component: migrate' "migration policy selects component=migrate"
assert_contains "$TMP_DIR/migrate-netpol.yaml" 'port: 5432' "migration policy allows PostgreSQL egress"
render_ok networkpolicy-no-migration --set networkPolicy.enabled=true --set migration.enabled=false
assert_count "$TMP_DIR/networkpolicy-no-migration.yaml" '^kind: NetworkPolicy$' 2 "migration-disabled release renders no migrate policy"

# NetworkPolicyPeer.podSelector must be a LabelSelector. The chart accepts a
# bare label map and wraps it in matchLabels; a bare map would otherwise be
# silently dropped by the API server and allow every pod in the namespace.
render_ok networkpolicy-bare-selector \
  --set networkPolicy.enabled=true \
  --set-json 'networkPolicy.monitoring.podSelector={"app.kubernetes.io/name":"prometheus"}'
if grep -A1 -F 'podSelector:' "$TMP_DIR/networkpolicy-bare-selector.yaml" | grep -q 'matchLabels:'; then
  pass
else
  fail "bare NetworkPolicy podSelector was not wrapped in matchLabels"
fi
assert_contains "$TMP_DIR/networkpolicy-bare-selector.yaml" 'app.kubernetes.io/name: prometheus' "bare NetworkPolicy selector keeps its labels"

# agent-events single source and explicit conflict validation.
render_ok topics \
  --set data.kafka.agentEventsTopic=im-agent-events \
  --set agentWorker.enabled=true \
  --set botWorker.enabled=true
extract_doc "$TMP_DIR/topics.yaml" Deployment "$PREFIX-msgworker" "$TMP_DIR/topic-msgworker.yaml"
extract_doc "$TMP_DIR/topics.yaml" Deployment "$PREFIX-agent-worker" "$TMP_DIR/topic-agent.yaml"
extract_doc "$TMP_DIR/topics.yaml" Deployment "$PREFIX-bot-worker" "$TMP_DIR/topic-bot.yaml"
assert_contains "$TMP_DIR/topic-msgworker.yaml" 'value: "im-agent-events"' "msgworker publishes to data.kafka.agentEventsTopic"
assert_contains "$TMP_DIR/topic-agent.yaml" 'value: "im-agent-events"' "agent-worker defaults to data.kafka.agentEventsTopic"
assert_contains "$TMP_DIR/topic-bot.yaml" 'value: "im-agent-events"' "bot-worker defaults to data.kafka.agentEventsTopic"
render_ok topic-equal --set agentWorker.kafka.topic=agent-events --set data.kafka.agentEventsTopic=agent-events
render_fail topic-conflict "conflicts with data.kafka.agentEventsTopic" --set agentWorker.kafka.topic=other
render_fail bot-topic-conflict "conflicts with data.kafka.agentEventsTopic" --set botWorker.events.topic=other

# Migration and application DB_MIGRATE ordering.
cat >"$TMP_DIR/extra-env.yaml" <<'EOF'
extraEnv:
  - name: CHART_TEST_EXTRA
    value: "1"
EOF
render_ok db-migrate -f "$TMP_DIR/extra-env.yaml"
extract_doc "$TMP_DIR/db-migrate.yaml" Job "$PREFIX-migrate" "$TMP_DIR/migrate-job.yaml"
extract_doc "$TMP_DIR/db-migrate.yaml" Deployment "$PREFIX-gateway" "$TMP_DIR/gateway-deploy.yaml"
assert_contains "$TMP_DIR/migrate-job.yaml" 'name: CHART_TEST_EXTRA' "migration Job includes extraEnv"
assert_contains "$TMP_DIR/migrate-job.yaml" 'value: "on"' "migration Job forces DB_MIGRATE=on"
assert_contains "$TMP_DIR/gateway-deploy.yaml" 'value: "off"' "application Deployment forces DB_MIGRATE=off"
extra_line=$(line_of "$TMP_DIR/migrate-job.yaml" 'name: CHART_TEST_EXTRA')
migrate_line=$(line_of "$TMP_DIR/migrate-job.yaml" 'name: DB_MIGRATE')
if [ -n "$extra_line" ] && [ -n "$migrate_line" ] && [ "$migrate_line" -gt "$extra_line" ]; then
  pass
else
  fail "migration DB_MIGRATE must come after extraEnv"
fi
extra_line=$(line_of "$TMP_DIR/gateway-deploy.yaml" 'name: CHART_TEST_EXTRA')
app_line=$(line_of "$TMP_DIR/gateway-deploy.yaml" 'name: DB_MIGRATE')
if [ -n "$extra_line" ] && [ -n "$app_line" ] && [ "$app_line" -gt "$extra_line" ]; then
  pass
else
  fail "application DB_MIGRATE must come after extraEnv"
fi
render_fail db-migrate-override "DB_MIGRATE must not be set through extraEnv" \
  --set 'extraEnv[0].name=DB_MIGRATE' --set 'extraEnv[0].value=on'
render_fail db-migrate-component-override "DB_MIGRATE must not be set through extraEnv" \
  --set 'gateway.extraEnv[0].name=DB_MIGRATE' --set 'gateway.extraEnv[0].value=on'

# Migration TTL: default 3600, override rendered, null keeps the hook Job.
assert_contains "$TMP_DIR/migrate-job.yaml" 'ttlSecondsAfterFinished: 3600' "migration Job renders the default TTL"
render_ok migrate-ttl --set migration.ttlSecondsAfterFinished=60
extract_doc "$TMP_DIR/migrate-ttl.yaml" Job "$PREFIX-migrate" "$TMP_DIR/migrate-ttl-job.yaml"
assert_contains "$TMP_DIR/migrate-ttl-job.yaml" 'ttlSecondsAfterFinished: 60' "migration TTL follows migration.ttlSecondsAfterFinished"
render_ok migrate-ttl-disabled --set migration.ttlSecondsAfterFinished=null
assert_not_contains "$TMP_DIR/migrate-ttl-disabled.yaml" 'ttlSecondsAfterFinished' "migration TTL is omitted when set to null"

# Other validation rules.
render_fail msgworker-needs-gateway "msgworker.enabled=true requires gateway.enabled=true" --set gateway.enabled=false
render_fail agent-needs-msgworker "requires msgworker.enabled=true" --set msgworker.enabled=false --set agentWorker.enabled=true
render_fail bot-needs-msgworker "requires msgworker.enabled=true" --set msgworker.enabled=false --set botWorker.enabled=true
render_fail production-bootstrap "openfga.autoBootstrap=true is not allowed" --set openfga.autoBootstrap=true
render_fail bad-schema "Additional property metrics is not allowed" --set gateway.ports.metrics=9000
render_fail bad-schema-type "Invalid type. Expected: integer" --set gateway.replicas=one

# minDomains is rendered on 1.28+ and stripped on 1.27.
render_ok mindomains-127 -f "$CHART/values-ha.yaml" --kube-version 1.27.0
assert_count "$TMP_DIR/mindomains-127.yaml" 'minDomains:' 0 "minDomains is stripped below Kubernetes 1.28"
render_ok mindomains-128 -f "$CHART/values-ha.yaml" --kube-version 1.28.0
assert_count "$TMP_DIR/mindomains-128.yaml" 'minDomains:' 2 "minDomains renders on Kubernetes 1.28+"

# Profile-specific wiring.
extract_doc "$TMP_DIR/values-ha.yaml" Ingress "$PREFIX-gateway" "$TMP_DIR/ha-ingress.yaml"
assert_contains "$TMP_DIR/ha-ingress.yaml" 'ingressClassName: "traefik"' "values-ha uses Traefik as the default HA ingress"
assert_contains "$TMP_DIR/ha-ingress.yaml" 'traefik.ingress.kubernetes.io/router.entrypoints: websecure' "values-ha renders the Traefik websecure annotation"
assert_contains "$TMP_DIR/ha-ingress.yaml" 'traefik.ingress.kubernetes.io/router.tls: "true"' "values-ha renders the Traefik TLS annotation"
assert_not_contains "$TMP_DIR/ha-ingress.yaml" 'nginx.ingress.kubernetes.io' "values-ha has no nginx annotations"
extract_doc "$TMP_DIR/values-ha.yaml" NetworkPolicy "$PREFIX-gateway" "$TMP_DIR/ha-gateway-netpol.yaml"
assert_contains "$TMP_DIR/ha-gateway-netpol.yaml" 'kubernetes.io/metadata.name: "traefik"' "values-ha allows the Traefik namespace"
assert_contains "$TMP_DIR/ha-gateway-netpol.yaml" 'app.kubernetes.io/name: traefik' "values-ha selects Traefik pods"

extract_doc "$TMP_DIR/values-im-ha.yaml" Ingress "$PREFIX-gateway" "$TMP_DIR/im-ha-ingress.yaml"
assert_contains "$TMP_DIR/im-ha-ingress.yaml" 'ingressClassName: "traefik"' "values-im-ha uses Traefik"
assert_contains "$TMP_DIR/im-ha-ingress.yaml" 'traefik.ingress.kubernetes.io/router.tls: "true"' "values-im-ha renders the Traefik TLS annotation"
extract_doc "$TMP_DIR/values-im-bot-ha.yaml" Ingress "$PREFIX-gateway" "$TMP_DIR/im-bot-ha-ingress.yaml"
assert_contains "$TMP_DIR/im-bot-ha-ingress.yaml" 'ingressClassName: "traefik"' "values-im-bot-ha uses Traefik"

# Legacy nginx overlay drops the inherited Traefik annotations and selector.
extract_doc "$TMP_DIR/values-ha-nginx.yaml" Ingress "$PREFIX-gateway" "$TMP_DIR/ha-nginx-ingress.yaml"
assert_contains "$TMP_DIR/ha-nginx-ingress.yaml" 'ingressClassName: "nginx"' "values-ha-nginx switches to the nginx class"
assert_contains "$TMP_DIR/ha-nginx-ingress.yaml" 'nginx.ingress.kubernetes.io/proxy-read-timeout' "values-ha-nginx gets WebSocket annotations"
assert_not_contains "$TMP_DIR/ha-nginx-ingress.yaml" 'traefik.ingress.kubernetes.io' "values-ha-nginx removes the Traefik annotations"
extract_doc "$TMP_DIR/values-ha-nginx.yaml" NetworkPolicy "$PREFIX-gateway" "$TMP_DIR/ha-nginx-netpol.yaml"
assert_contains "$TMP_DIR/ha-nginx-netpol.yaml" 'kubernetes.io/metadata.name: "ingress-nginx"' "values-ha-nginx allows the ingress-nginx namespace"
assert_not_contains "$TMP_DIR/ha-nginx-netpol.yaml" 'app.kubernetes.io/name: traefik' "values-ha-nginx drops the Traefik pod selector"

extract_doc "$TMP_DIR/values-ha-lab.yaml" Ingress "$PREFIX-gateway" "$TMP_DIR/lab-ingress.yaml"
assert_contains "$TMP_DIR/lab-ingress.yaml" 'ingressClassName: "traefik"' "values-ha-lab uses Traefik"
assert_not_contains "$TMP_DIR/lab-ingress.yaml" 'host:' "values-ha-lab ingress is hostless"
assert_contains "$TMP_DIR/values-ha-lab.yaml" 'nonoka.io/app: "true"' "values-ha-lab selects app-labelled nodes"
extract_doc "$TMP_DIR/values-ha-lab.yaml" Deployment "$PREFIX-agent-worker" "$TMP_DIR/lab-agent-deploy.yaml"
assert_contains "$TMP_DIR/lab-agent-deploy.yaml" 'name: AGENT_FAKE_RUNTIME' "values-ha-lab enables the fake Agent runtime"
assert_contains "$TMP_DIR/lab-agent-deploy.yaml" 'value: "true"' "values-ha-lab fake runtime is on"
assert_contains "$TMP_DIR/values-ha-lab.yaml" 'bcrypt_cost: 4' "values-ha-lab lowers bcrypt cost"
assert_contains "$TMP_DIR/values-ha-lab.yaml" 'login_ip_per_minute: 100000' "values-ha-lab raises auth rate limits"
assert_count "$TMP_DIR/values-ha-lab.yaml" '^      enabled: false$' 3 "values-ha-lab disables search for gateway/msgworker/agent-worker"
assert_count "$TMP_DIR/values-ha-lab.yaml" '^kind: PodDisruptionBudget$' 4 "values-ha-lab renders four PDBs"
# The lab scales gateway/msgworker with HPA; agent/bot stay at fixed replicas
# so the agent fault drills have a stable pair of workers to kill.
assert_count "$TMP_DIR/values-ha-lab.yaml" '^kind: HorizontalPodAutoscaler$' 2 "values-ha-lab renders two HPAs"
assert_count "$TMP_DIR/values-ha-lab.yaml" '^kind: NetworkPolicy$' 5 "values-ha-lab renders four component policies plus migrate"

extract_doc "$TMP_DIR/values-kind.yaml" Service "$PREFIX-gateway" "$TMP_DIR/kind-gateway-service.yaml"
assert_contains "$TMP_DIR/kind-gateway-service.yaml" 'nodePort: 30080' "values-kind keeps NodePort 30080"
assert_contains "$TMP_DIR/values-kind.yaml" 'value: "ws://127.0.0.1:18000/ws"' "values-kind keeps the lab public URL"
assert_contains "$TMP_DIR/values-kind.yaml" 'name: AGENT_FAKE_RUNTIME' "values-kind enables the fake Agent runtime"

echo
echo "==> chart assertions: $PASS passed, $FAIL failed"
if [ "$FAIL" -ne 0 ]; then
  exit 1
fi
