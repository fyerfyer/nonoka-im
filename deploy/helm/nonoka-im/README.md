# nonoka-im Helm chart

Self-contained Helm chart for the nonoka-im server processes. It installs up to four workloads plus one migration Job, with component toggles and ready-to-use profiles.

The chart does **not** include the Next.js web frontend and does **not** install PostgreSQL, Redis, MongoDB, Kafka or OpenFGA. There are no dependency charts; all dependencies are external. The chart never creates application Secrets or provider keys.

## Workloads and component matrix

| Value | Deployment | Binary | Default | Ports | Purpose |
| --- | --- | --- | --- | --- | --- |
| `gateway.enabled` | `<fullname>-gateway` | `/app/nonoka-im` | `true` | HTTP/WS `8000`, gRPC `9002`, metrics on HTTP | HTTP API, WebSocket gateway, internal PushService |
| `msgworker.enabled` | `<fullname>-msgworker` | `/app/msgworker` | `true` | health + metrics `18001` | Kafka `im-messages` consumer, persistence, fan-out |
| `agentWorker.enabled` | `<fullname>-agent-worker` | `/app/agent-worker` | `false` | health `8090`, metrics `8091` | Kafka `agent-events` consumer and AI run executor |
| `botWorker.enabled` | `<fullname>-bot-worker` | `/app/bot-worker` | `false` | health `8092`, metrics `8093` | External bot webhook delivery |
| `migration.enabled` | `<fullname>-migrate` | `/app/nonoka-migrate` | `true` | none | pre-install/pre-upgrade PostgreSQL migration hook |

Selector labels are fixed: `app.kubernetes.io/name=nonoka-im`, `app.kubernetes.io/instance=<release>` and `app.kubernetes.io/component=<gateway|msgworker|agent-worker|bot-worker|migrate>`.

The chart never leaves dangling objects behind disabled components: Deployments, Services, PDBs, HPAs, NetworkPolicies and ServiceMonitors render only for enabled components. The migration Job renders when `migration.enabled=true` and at least one application component is enabled.

### Valid component combinations

- `msgworker.enabled=true` requires `gateway.enabled=true`.
- `agentWorker.enabled=true` or `botWorker.enabled=true` requires `msgworker.enabled=true`.
- `gateway.grpcService.enabled=false` is rejected while msgworker or agent-worker is enabled because both need the headless gateway-grpc Service.
- `gateway.enabled=false` plus `msgworker.enabled=false` renders no workloads and no migration Job.

The gateway always exposes the agent and bot APIs even in the IM-only profile. IM-only still requires OpenFGA and a shared `AGENT_SECRET_KEY`; `BOT_SECRET_KEY` falls back to it.

## Profiles

All profiles are overlays on `values.yaml`. Pass exactly one profile unless you are deliberately composing overlays.

| File | Components | Intended use |
| --- | --- | --- |
| `values.yaml` | gateway + msgworker | Safe default; same component set as `values-im.yaml` |
| `values-im.yaml` | gateway + msgworker | Explicit IM-only profile |
| `values-im-bot.yaml` | gateway + msgworker + bot-worker | External bots without the AI Agent worker |
| `values-full.yaml` | all four | Functional single-replica install of everything |
| `values-im-ha.yaml` | gateway + msgworker | Production IM-only HA: multi-replica, PDB, HPA, NetworkPolicy, Traefik ingress |
| `values-im-bot-ha.yaml` | gateway + msgworker + bot-worker | Production IM + external bot HA with the same controls |
| `values-ha.yaml` | all four | Full production HA reference: multi-replica, PDB, HPA, NetworkPolicy, Traefik ingress |
| `values-ha-nginx.yaml` | overlay | Legacy ingress-nginx ingress/NetworkPolicy overlay for the HA profiles; ingress-nginx is EOL |
| `values-ha-lab.yaml` | all four | Multi-node kind HA lab: Traefik, fake Agent runtime, fast drills |
| `values-kind.yaml` | all four | Single-node kind quick lab: NodePort, fake Agent runtime |

Examples:

```bash
# IM-only (default)
helm upgrade --install nonoka-im deploy/helm/nonoka-im \
  --namespace im --create-namespace \
  -f deploy/helm/nonoka-im/values-im.yaml

# IM + external bots
helm upgrade --install nonoka-im deploy/helm/nonoka-im \
  --namespace im -f deploy/helm/nonoka-im/values-im-bot.yaml

# IM-only HA (Traefik; replace the host/TLS and OpenFGA ids first)
helm upgrade --install nonoka-im deploy/helm/nonoka-im \
  --namespace im -f deploy/helm/nonoka-im/values-im-ha.yaml \
  --set-string openfga.storeId=<store-id> \
  --set-string openfga.modelId=<model-id>

# Full profile
helm upgrade --install nonoka-im deploy/helm/nonoka-im \
  --namespace im -f deploy/helm/nonoka-im/values-full.yaml

# Full HA reference (Traefik; replace the ingress host/TLS and OpenFGA ids first)
helm upgrade --install nonoka-im deploy/helm/nonoka-im \
  --namespace im -f deploy/helm/nonoka-im/values-ha.yaml \
  --set-string openfga.storeId=<store-id> \
  --set-string openfga.modelId=<model-id>

# Legacy ingress-nginx overlay (EOL; migrate to Traefik instead)
helm upgrade --install nonoka-im deploy/helm/nonoka-im \
  --namespace im -f deploy/helm/nonoka-im/values-ha.yaml \
  -f deploy/helm/nonoka-im/values-ha-nginx.yaml
```

The lab profiles are intentionally permissive. Do not reuse `values-ha-lab.yaml` or `values-kind.yaml` as a production overlay.

## Prerequisites

- Kubernetes 1.27 or newer. PDBs use `unhealthyPodEvictionPolicy`; `minDomains` on topology spread is only rendered on 1.28+ (see below).
- Helm 3.8+ or Helm 4. The repository CI uses Helm 3.16.
- An existing image containing all five binaries. The default image is `nonoka-im:dev`.
- Reachable PostgreSQL, Redis, MongoDB, Kafka and OpenFGA endpoints.
- A pre-created Secret with the application secrets. The chart never creates a Secret.
- An ingress controller (optional), metrics-server for HPA (optional) and Prometheus Operator CRDs for ServiceMonitor (optional).

No RBAC objects are created. All workloads share one ServiceAccount with `automountServiceAccountToken: false`; `serviceAccount.annotations` (merged with `commonAnnotations`) is rendered for workload-identity or policy annotations.

## Required Secret keys

The existing Secret is attached with `envFrom` to every enabled workload and to the migration Job. Explicit environment variables rendered from values take precedence over the same key in `envFrom`; `DB_MIGRATE` is always forced by the chart.

| Key | Required by | Notes |
| --- | --- | --- |
| `AUTH_JWT_SECRET` | gateway | Random 32+ bytes. Overrides `auth.jwt_secret` in the ConfigMap. |
| `INTERNAL_PUSH_TOKEN` | gateway, msgworker, agent-worker | Random 32+ bytes. All processes must share it. |
| `AGENT_WORKER_JWT_SECRET` | gateway, agent-worker | Agent-to-IM JWT signing key, 32+ bytes. |
| `AGENT_SECRET_KEY` | gateway, agent-worker | Credential sealing key, 32+ bytes. Keep stable across upgrades. |
| `BOT_SECRET_KEY` | gateway, bot-worker | Bot token/webhook sealing key, 32+ bytes. Bot-worker falls back to `AGENT_SECRET_KEY`; production should set a dedicated value. |
| `OPENFGA_API_URL`, `OPENFGA_STORE_ID`, `OPENFGA_MODEL_ID` | gateway, agent-worker, bot-worker | May live in the Secret or in `openfga.*` values. |
| `OPENFGA_API_TOKEN` | all processes using OpenFGA | Optional only when OpenFGA runs without auth. |
| `POSTGRES_DSN` | gateway, msgworker, agent-worker, bot-worker, migration | Used when `data.postgres.dsn` is empty. |
| `MONGODB_URI` | gateway, msgworker, agent-worker, bot-worker | Used when `data.mongodb.uri` is empty. |
| `REDIS_ADDR` / `REDIS_ADDRS` / `REDIS_PASSWORD` / `REDIS_USERNAME` | gateway, msgworker, agent-worker, bot-worker | Used when the corresponding `data.redis.*` value is empty. |
| `KAFKA_BROKERS` | gateway, msgworker, agent-worker, bot-worker | Used when `data.kafka.brokers` is empty. |
| `DEEPSEEK_API_KEY` (or the provider key named by `model_catalog.key_ref`) | gateway admin, agent-worker | Provider keys are never read from YAML. Only needed when the Agent worker or a real model is used. |
| `MEDIA_URL_SECRET` | gateway | Optional; falls back to `AGENT_SECRET_KEY`. |
| `OBSERVABILITY_PPROF_TOKEN`, `OBSERVABILITY_METRICS_TOKEN` | gateway, workers | Optional when pprof is disabled and `/metrics` is not protected. Required whenever `observability.pprofDisabled: false` (lab only); `scripts/k8s-up.sh` generates the pprof token for the lab Secret. |

`observability.pprofDisabled` defaults to `true`. Only the lab profiles (`values-ha-lab.yaml`, `values-kind.yaml`) set it to `false`, and pprof stays token-protected even there. Do not copy that lab override into a production values file.

Per profile:

| Profile | Additional Secret requirements |
| --- | --- |
| IM-only (`values-im.yaml`) | Core gateway/worker keys: `AUTH_JWT_SECRET`, `INTERNAL_PUSH_TOKEN`, `AGENT_WORKER_JWT_SECRET`, `AGENT_SECRET_KEY`, OpenFGA, PostgreSQL, MongoDB, Redis, Kafka. The gateway still needs OpenFGA and `AGENT_SECRET_KEY`. |
| IM + bot (`values-im-bot.yaml`) | IM-only keys plus a dedicated `BOT_SECRET_KEY` (or a deliberate fallback to `AGENT_SECRET_KEY`). |
| Full (`values-full.yaml`) | IM + bot keys plus an LLM provider key for the Agent worker. |
| HA IM-only (`values-im-ha.yaml`) | IM-only keys plus a TLS Secret named by `gateway.ingress.tls`. |
| HA IM + bot (`values-im-bot-ha.yaml`) | IM + bot keys plus a TLS Secret named by `gateway.ingress.tls`. |
| HA full (`values-ha.yaml`) | Full keys plus a TLS Secret named by `gateway.ingress.tls`. |
| HA lab / kind lab | The lab script creates `nonoka-im-secrets` with strong values and supplies the OpenFGA store/model ids. Labs still use `NONOKA_ENV=production` in the provided profiles. |

Create a complete Secret for the full/HA profile (the example is intentionally incomplete; add provider keys and optional passwords as needed):

```bash
kubectl create namespace im
kubectl -n im create secret generic nonoka-im-secrets \
  --from-literal=AUTH_JWT_SECRET="$(openssl rand -hex 32)" \
  --from-literal=INTERNAL_PUSH_TOKEN="$(openssl rand -hex 32)" \
  --from-literal=AGENT_WORKER_JWT_SECRET="$(openssl rand -hex 32)" \
  --from-literal=AGENT_SECRET_KEY="$(openssl rand -hex 32)" \
  --from-literal=BOT_SECRET_KEY="$(openssl rand -hex 32)" \
  --from-literal=OPENFGA_API_URL="http://<openfga-host>:8080" \
  --from-literal=OPENFGA_STORE_ID="<store-id>" \
  --from-literal=OPENFGA_MODEL_ID="<model-id>" \
  --from-literal=OPENFGA_API_TOKEN="<openfga-token>" \
  --from-literal=POSTGRES_DSN="host=<host> user=<user> password=<password> dbname=nonoka port=5432 sslmode=disable" \
  --from-literal=MONGODB_URI="mongodb://<host>:27017/?replicaSet=<rs>" \
  --from-literal=REDIS_ADDR="<redis-host>:6379" \
  --from-literal=KAFKA_BROKERS="<broker-1>:9092,<broker-2>:9092,<broker-3>:9092" \
  --from-literal=DEEPSEEK_API_KEY="<provider-key>"
```

`data.postgres.dsn`, `data.mongodb.uri`, `data.redis.password`, etc. are conveniences for lab installs. Prefer the Secret for production. Secret contents from `existingSecret` never enter rendered manifests, but anything you put in a values file (including `data.*` passwords) is part of the Helm release and should be treated as non-confidential.

Changing `existingSecret` contents does not change the pod template. Restart consumers after rotating a secret in place:

```bash
kubectl -n im rollout restart deployment -l app.kubernetes.io/name=nonoka-im
```

## Values schema and cross-field validation

`values.schema.json` provides moderate strictness: it validates types, required booleans, port ranges, enums for `nonokaEnv`, Redis mode, Service type, ingress path types, HPA/PDB fields and topology spread policies. Unknown top-level groups are allowed, but `gateway.ports` rejects unknown keys, so the removed `gateway.ports.metrics` fails validation instead of silently doing nothing.

`templates/validate.yaml` adds cross-field checks with actionable messages:

- msgworker requires gateway;
- agent-worker or bot-worker requires msgworker;
- PDB enabled with effective replicas <= 1;
- HPA `maxReplicas` < `minReplicas`;
- ingress enabled with no `gateway.publicUrl` and no non-empty host;
- `NONOKA_ENV=production` with `openfga.autoBootstrap=true`;
- `gateway.grpcService.enabled=false` while msgworker or agent-worker is enabled;
- `agentWorker.kafka.topic` or `botWorker.events.topic` explicitly set to a value that differs from `data.kafka.agentEventsTopic`;
- `DB_MIGRATE` supplied through `extraEnv` at any scope.

### agent-events topic

`data.kafka.agentEventsTopic` is the single source for the topic name. `agentWorker.kafka.topic` and `botWorker.events.topic` default to empty and fall back to it; if you set either explicitly, it must match. msgworker, agent-worker, bot-worker and the rendered worker ConfigMaps all use the same value.

`agentWorker.kafka.ensureTopics` owns broker-side creation of `agent-events` and its DLQ topic. msgworker publishes to the topic but does not create it. Set `agentWorker.kafka.ensureTopics=true` only in labs or when the broker allows topic creation; production should pre-create `agent-events` and `agent-events-dlq` with the intended partition count and replication factor. The same topic is consumed by bot-worker when that component is enabled.

## Ports and addresses

| Component | Container port | Service port |
| --- | --- | --- |
| gateway | `gateway.ports.http` (default 8000), `gateway.ports.grpc` (default 9002) | `gateway.service.port` (default 8000), headless gateway-grpc on `gateway.ports.grpc` |
| msgworker | `msgworker.ports.metrics` (18001) | same |
| agent-worker | `agentWorker.ports.health` (8090), `agentWorker.ports.metrics` (8091) | same |
| bot-worker | `botWorker.ports.health` (8092), `botWorker.ports.metrics` (8093) | same |

The gateway ConfigMap is generated from `files/gateway.yaml` and writes:

```yaml
server:
  http:
    addr: 0.0.0.0:<gateway.ports.http>
  grpc:
    addr: 0.0.0.0:<gateway.ports.grpc>
```

An explicit `config.gateway.server.http.addr` or `config.gateway.server.grpc.addr` wins over the port-derived value. Gateway metrics share the HTTP listener; there is no separate metrics port. `prometheus.io/port` and the ServiceMonitor use the HTTP port.

`agentWorker.imHttpUrl` defaults to `http://<fullname>-gateway:<gateway.service.port>` (Service port, not the container port). msgworker and agent-worker dial the headless `<fullname>-gateway-grpc:<gateway.ports.grpc>` Service. Override `agentWorker.imHttpUrl`, `msgworker.gatewayGrpcAddr` or `agentWorker.gatewayGrpcAddr` if another proxy fronts the gateway.

Custom ports example:

```yaml
gateway:
  ports:
    http: 18000
    grpc: 19002
  service:
    port: 18080
```

This renders `server.http.addr: 0.0.0.0:18000`, `server.grpc.addr: 0.0.0.0:19002`, container ports 18000/19002 and `IM_HTTP_URL=http://<release>-gateway:18080`.

`GATEWAY_WS_ADDR` is derived in this order:

1. `gateway.publicUrl`, verbatim (for example `wss://im.example.com/ws`);
2. the first non-empty `gateway.ingress.hosts[].host`, using `wss://` when `gateway.ingress.tls` is non-empty and `ws://` otherwise;
3. the in-cluster Service DNS name `ws://<fullname>-gateway.<namespace>.svc.<clusterDomain>:<gateway.service.port>/ws`.

Hostless ingress requires `gateway.publicUrl`; validation fails otherwise because the chart cannot derive a browser URL.

## Scheduling, HPA and PDB

`global` provides scheduling defaults for every workload:

```yaml
global:
  nodeSelector: {}
  tolerations: []
  affinity: {}
  topologySpreadConstraints: []
```

NodeSelector maps are merged key by key; the component value wins on conflicting keys. For tolerations, affinity and topology spread, a non-empty component value replaces the global default. This makes it possible to set a lab-wide node selector and still give one workload a different affinity.

When HPA is enabled, the Deployment's `spec.replicas` is set to `hpa.minReplicas`, not the component `replicas`, so a Helm upgrade cannot reset the workload below the HPA floor. The PDB effective replica count is `max(replicas, hpa.minReplicas when hpa.enabled)`. A PDB is rendered only when that effective count is greater than 1, and validation rejects `pdb.enabled=true` when it is not.

`values-ha.yaml` enables HPA for all four workloads. Set `metrics` on an HPA to use arbitrary `autoscaling/v2` metrics; otherwise the chart targets CPU utilization. The default behavior scales up quickly and scales down slowly (300-second stabilization, at most one pod per 120 seconds); the lab profile shortens those windows.

CPU utilization is measured against the container request, not the limit. Size the request so idle usage is comfortably below the target; otherwise the HPA will keep the workload scaled up even with no traffic. In the lab, msgworker Kafka polling idles around 80m; a 100m request made that ~60% of request and pinned the 60% HPA at max. `values-ha-lab.yaml` uses a 200m request for msgworker so idle is ~30–40% and scale-down works. Gateway/agent/bot idle usage is much lower and can stay at 100m.

Topology spread constraints get a `labelSelector` for their workload unless one is supplied. `values-ha.yaml` uses `kubernetes.io/hostname` with `DoNotSchedule` and `minDomains: 2` for gateway and msgworker. `minDomains` is beta in Kubernetes 1.28 and enabled by default there; the chart template removes it when rendering for an older API server (`--kube-version <1.28`), so the overlay still renders on 1.27. On 1.28+ with `DoNotSchedule`, make sure the schedulable app node count is at least two or pods stay Pending.

PDB example:

```yaml
gateway:
  pdb:
    enabled: true
    maxUnavailable: 1
    unhealthyPodEvictionPolicy: AlwaysAllow
```

## NetworkPolicy

`networkPolicy.enabled=true` renders one policy per enabled component plus one policy for the migration Job.

- Ingress is default-deny. Allowed ingress is:
  - gateway HTTP from the ingress controller namespace when Ingress is enabled;
  - gateway HTTP from `networkPolicy.gatewayPublicCIDRs` when Ingress is disabled and the gateway Service is NodePort/LoadBalancer;
  - gateway HTTP/gRPC and worker health/metrics from `networkPolicy.ingressNamespace` (empty means the release namespace);
  - worker health/metrics and gateway metrics from the monitoring namespace;
  - probe traffic from `networkPolicy.probeCIDRs` to each component's health/metrics ports.
- Egress is default-deny. Allowed egress is:
  - DNS to `networkPolicy.egress.dnsNamespace` on UDP/TCP 53;
  - all ports to `networkPolicy.egress.appNamespace` (empty means the release namespace), used for in-cluster application and data services;
  - TCP to `networkPolicy.egress.dataCIDRs` on `networkPolicy.egress.dataPorts`;
  - TCP to `networkPolicy.egress.httpsCIDRs` on `networkPolicy.egress.httpsPort` for provider APIs, MCP servers and HTTPS webhooks.
- The migration policy selects `app.kubernetes.io/component=migrate` and allows DNS plus PostgreSQL (5432) egress to `appNamespace` and `dataCIDRs`.

Ingress namespace and egress application namespace are deliberately separate. If callers and data services live in different namespaces, set both. The extended `dataPorts` default covers PostgreSQL 5432, Redis 6379/26379, Redis Cluster bus 16379, MongoDB 27017, Kafka 9092, OpenFGA 8080, OTLP 4317/4318 and Meilisearch 7700.

`allowAllEgress: true` renders `egress: [{}]`, i.e. it permits all egress. Use it only when another layer enforces egress policy. `probeCIDRs` must be populated when the CNI enforces host-to-pod probe traffic; some CNIs treat kubelet probes differently. `networkPolicy.ingressController.podSelector` and `networkPolicy.monitoring.podSelector` accept a full LabelSelector or a bare label map; the chart wraps bare maps in `matchLabels`. A probe `ipBlock` cannot distinguish node IPs from pod IPs, so do not include the whole pod CIDR (for example `10.0.0.0/8`); that would allow every namespace and defeat the isolation rules.

The kind-default CNI (`kindnet`) does not enforce NetworkPolicy. The objects still render and are useful with Calico or Cilium, but a plain single-node kind run does not prove isolation. `gatewayPublicCIDRs` is empty by default, so a NodePort/LoadBalancer gateway behind default-deny remains reachable only from the configured in-cluster namespaces until you add public CIDRs.

## Ingress and Traefik

The optional gateway Ingress supports any controller. Traefik v3 is the supported HA default in `values-ha.yaml`, `values-im-ha.yaml` and `values-im-bot-ha.yaml`, with `ingressClassName: traefik`, TLS on the `websecure` entrypoint and a NetworkPolicy scoped to `networkPolicy.ingressController.namespace: traefik` plus `app.kubernetes.io/name: traefik` pods. Nginx WebSocket annotations are injected only when `gateway.ingress.className` contains `nginx`:

- `proxy-read-timeout: 3600`
- `proxy-send-timeout: 3600`
- `proxy-buffering: off`
- `proxy-request-buffering: off`
- `proxy-body-size: 12m`

Other controllers receive exactly `gateway.ingress.annotations` (plus `commonAnnotations`). TLS is configured with `gateway.ingress.tls`; the chart does not issue certificates.

`values-ha-nginx.yaml` is an explicit legacy overlay for existing ingress-nginx installations. It sets `className: nginx`, removes the inherited Traefik annotations and switches the NetworkPolicy to the `ingress-nginx` namespace. ingress-nginx reached end of life in March 2026; do not use this overlay for a new deployment.

Hostless rules (`host: ""`) are supported, which is useful for a lab ingress that accepts any host. When Ingress is enabled and no rule has a non-empty host, `gateway.publicUrl` is required.

Traefik v3 example:

```yaml
gateway:
  publicUrl: ws://127.0.0.1:18000/ws
  service:
    type: ClusterIP
    port: 8000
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

# When NetworkPolicy is enabled, allow Traefik's namespace instead of the
# ingress-nginx default.
networkPolicy:
  ingressController:
    namespace: traefik
    podSelector: {}
```

Traefik handles WebSocket upgrades without the nginx annotations. For long-lived connections, check the entrypoint's transport timeouts (`respondingTimeouts.readTimeout` / `idleTimeout`) and raise them when your environment closes idle WebSockets. The HA profiles terminate TLS on the `websecure` entrypoint with the Secret named by `gateway.ingress.tls`; add cert-manager or pre-create that Secret. The HA lab exposes Traefik as NodePort 30080, mapped to host port 18000 by the kind cluster.

No session affinity is configured. Each WebSocket connection stays on the gateway that accepted it; cross-node pushes go through Redis routing and the gRPC PushService. New connections may land on any gateway.

## Migration semantics

The migration Job is a Helm hook:

- events: `pre-install,pre-upgrade`
- weight: `0`
- delete policy: `before-hook-creation`
- `restartPolicy: Never`, `backoffLimit: 2`, `activeDeadlineSeconds: 600`, `ttlSecondsAfterFinished: 3600`
- command: `/app/nonoka-migrate`
- same image and security context as the workloads
- the namespace `default` ServiceAccount with token automount disabled (pre-install hooks run before the chart ServiceAccount exists; the job only needs PostgreSQL)
- `envFrom` the existing Secret, then `extraEnv`, then a forced `DB_MIGRATE=on` as the last explicit env entry

Application Deployments force `DB_MIGRATE=off` after `extraEnv` and `envFrom`. `extraEnv` is validated to reject any `DB_MIGRATE` entry, so the migration switch cannot be overridden by accident.

The hook runs before the new application pods are created. Use expand/contract migrations:

1. Ship additive schema changes (new nullable columns, new tables, new indexes) with the old code still running.
2. Roll out code that writes and reads the new shape.
3. Remove old columns/tables in a later release after the previous version is no longer running.

The migration runner has no automatic down migrations. A `helm rollback` only changes the application image/config; it does not reverse schema changes. Back up the database before a release with destructive DDL, and prefer separate review/approval for contract steps. Do not run migrations through a transaction-pooling PgBouncer; the runner needs session-level advisory locks. If the hook fails, fix the database or migration, then rerun `helm upgrade`; the Job is replaced on the next attempt.

The migration Job is a hook, so it is not release-managed after execution. By default the TTL controller deletes a completed Job one hour after it finishes (`migration.ttlSecondsAfterFinished: 3600`). Set it to `null` to keep the Job for inspection, or delete it manually.

## Observability

Pod annotations are enabled by default: `prometheus.io/scrape=true`, `prometheus.io/path=/metrics`, and the workload's metrics port. Gateway metrics share the HTTP listener.

`metrics.serviceMonitor.enabled=true` renders one ServiceMonitor per enabled component (gateway plus whatever workers are enabled). This requires the Prometheus Operator CRDs and is disabled by default. Set `metrics.serviceMonitor.labels` to match your Prometheus selector and `metrics.serviceMonitor.namespaceSelector` when Prometheus does not select the release namespace by default:

```yaml
metrics:
  serviceMonitor:
    enabled: true
    labels:
      release: kube-prometheus-stack
    namespaceSelector:
      matchNames:
        - im
```

Probe endpoints (`/healthz`, `/readyz`) are not exposed as scrape targets. The chart does not install the Prometheus Operator or any dashboard.

## Probes, rollout and termination

All workloads use the same probe shape, with per-workload paths, periods, timeouts and failure thresholds in values:

- `startupProbe` and `livenessProbe`: `GET /healthz`.
- `readinessProbe`: `GET /readyz`.
- Gateway probes use port `http`; msgworker uses its single `metrics` port; agent-worker and bot-worker use their `health` port.
- Gateway readiness checks Redis only. It intentionally does not use connection count: a busy gateway must stay in the Service.
- Worker readiness checks the consumer and storage dependencies implemented by each binary.

Deployments use `RollingUpdate` with `maxUnavailable: 0`, `maxSurge: 1` and `minReadySeconds: 10`. `terminationGracePeriodSeconds` is 60 by default. The gateway preStop hook sleeps 10 seconds before SIGTERM so the ingress controller can stop sending new connections while the process stops advertising itself and drains WebSockets. Workers sleep 5 seconds. Set `preStopSleepSeconds: 0` to disable a sleep.

All containers run as non-root with a read-only root filesystem, no privilege escalation, all capabilities dropped and `seccompProfile: RuntimeDefault`. An `emptyDir` is mounted at `/tmp`; the rest of the root filesystem is read-only.

## HA profile

`values-ha.yaml` is an overlay and a reference, not a complete production environment:

- all four components enabled;
- gateway 2 replicas, msgworker 3, agent-worker 2, bot-worker 2;
- HPA enabled for all four (gateway 2-6, msgworker 3-12, agent-worker 2-4, bot-worker 2-6);
- PDBs enabled with `maxUnavailable: 1` and `AlwaysAllow`;
- hostname topology spread with `DoNotSchedule`; gateway and msgworker use `minDomains: 2` on Kubernetes 1.28+;
- NetworkPolicy enabled, with RFC1918 data CIDRs as a starting point;
- Traefik v3 ingress on the `websecure` entrypoint with `nonoka.example.com` and `nonoka-im-tls` placeholders;
- `NONOKA_ENV=production`, OpenFGA auto-bootstrap disabled.

`values-im-ha.yaml` and `values-im-bot-ha.yaml` are the same HA reference with only the IM components (plus bot-worker in the second profile). They use the same replicas, HPA/PDB, topology spread, NetworkPolicy, Traefik ingress and production defaults for gateway and msgworker, and explicitly disable the components they do not own. Use them when the Agent platform is deployed separately or not at all.

`values-ha-nginx.yaml` is a legacy overlay, not a profile. Compose it after one of the HA profiles only while migrating an existing ingress-nginx installation:

```bash
helm upgrade --install nonoka-im deploy/helm/nonoka-im \
  --namespace im \
  -f deploy/helm/nonoka-im/values-ha.yaml \
  -f deploy/helm/nonoka-im/values-ha-nginx.yaml
```

ingress-nginx reached end of life in March 2026. New installs should use the Traefik default.

Replace the ingress host/TLS placeholders, the gateway `allowed_origins`/`cors_origins`, and provide the OpenFGA endpoint plus pinned store/model ids through the Secret or explicit values. Provide database endpoints through the Secret or `data.*`. If data services are outside the release namespace, populate `networkPolicy.egress.dataCIDRs` and set `networkPolicy.egress.appNamespace` correctly. With `DoNotSchedule`, `minDomains: 2` requires at least two schedulable node domains; `maxSkew: 1` alone does not prevent co-location on a single node. Size the node pool accordingly or relax the constraint to `ScheduleAnyway`.

## HA lab profile

`values-ha-lab.yaml` targets a multi-node kind lab with one control-plane plus three workers. The control-plane hosts the lab dependencies and is also app-eligible; worker nodes are app-eligible. The lab script must:

- label app nodes with `nonoka.io/app=true`;
- install Traefik v3 and expose NodePort 30080 mapped to host 18000;
- create `nonoka-im-secrets` and the OpenFGA store/model, then pass `openfga.storeId` and `openfga.modelId`;
- install metrics-server if HPA behavior is being tested.

The profile assumes:

- Traefik ingress, hostless rule and `gateway.publicUrl=ws://127.0.0.1:18000/ws`;
- gateway Service `ClusterIP` (traffic enters through the Ingress);
- all four workloads, PDB + HPA + NetworkPolicy enabled;
- hostname spread with `DoNotSchedule` and `minDomains: 2`;
- `global.nodeSelector: nonoka.io/app: "true"`;
- fake Agent runtime with a 2 s delay;
- search disabled;
- low bcrypt cost and high auth limits for load generation;
- fast drill knobs: short preStop sleeps, 30-second grace periods and aggressive HPA windows.

This lab is a regression and HA-behavior lab on a single host. Its results are not production capacity claims.

## Kind quick lab

`values-kind.yaml` is tuned for a single-node kind lab:

- image `nonoka-im:dev`, `IfNotPresent`;
- all four workloads (gateway 2, msgworker 2, agent-worker 1, bot-worker 1);
- gateway Service `NodePort` 30080; public URL `ws://127.0.0.1:18000/ws`;
- ingress, HPA and NetworkPolicy disabled;
- topology spread `ScheduleAnyway`;
- in-cluster endpoints `postgres`, `redis`, `mongo`, `kafka`, `openfga`;
- `KAFKA_ENSURE_TOPICS=true`, `KAFKA_STRICT_PARTITIONS=false`, `KAFKA_REPLICATION_FACTOR=1` and the agent equivalent;
- fake Agent runtime, search disabled, low bcrypt cost and relaxed admission limits.

The lab script must create `nonoka-im-secrets`, create the OpenFGA store/model, and pass the ids:

```bash
helm upgrade --install nonoka deploy/helm/nonoka-im \
  -f deploy/helm/nonoka-im/values-kind.yaml \
  --set-string openfga.storeId="$OPENFGA_STORE_ID" \
  --set-string openfga.modelId="$OPENFGA_MODEL_ID"
```

## Validation and chart tests

Run the chart assertion suite (Helm only; no cluster, Docker or kind):

```bash
make k8s-chart-test
```

`make k8s-lint` is an alias for the same suite so CI renders every profile and edge case.

The script runs `helm lint` and `helm template` for defaults and all nine profile files, plus the legacy nginx overlay composition, then asserts:

- expected Deployment/Service/PDB/HPA/NetworkPolicy/ServiceMonitor/Job/Ingress counts per profile;
- the IM-only and IM+Bot HA profiles render only their enabled components, with no agent-worker or bot-worker objects in `values-im-ha.yaml` and no agent-worker in `values-im-bot-ha.yaml`;
- `values-ha.yaml` and the IM HA profiles use the Traefik class and annotations, while `values-ha-nginx.yaml` switches to nginx and removes the Traefik annotations;
- no agent/bot objects when the corresponding toggle is disabled, even if their PDB/HPA toggles remain set;
- ConfigMap `server.http.addr` / `server.grpc.addr` follow `gateway.ports`, while `IM_HTTP_URL` follows `gateway.service.port`;
- explicit `config.gateway.server.*.addr` overrides are preserved;
- PDB renders from the HPA floor when `replicas=1` but `hpa.minReplicas>1`;
- PDB-with-effective-replica-1, HPA range, gRPC-disabled, missing hostless publicUrl, production auto-bootstrap, topic conflicts, `DB_MIGRATE` extraEnv and schema violations fail with the expected messages;
- NetworkPolicy probe CIDRs, gateway public CIDRs, ingress/egress namespace split, extended data ports and the migrate policy;
- agent-events topic consistency across msgworker, agent-worker and bot-worker;
- migration `DB_MIGRATE=on` and application `DB_MIGRATE=off` come after `extraEnv`;
- migration `ttlSecondsAfterFinished` renders from `migration.ttlSecondsAfterFinished`;
- `serviceAccount.annotations` and `commonAnnotations` render on the ServiceAccount;
- ServiceMonitor per enabled component and `namespaceSelector`;
- `minDomains` is stripped on Kubernetes 1.27 and rendered on 1.28+;
- Traefik/hostless ingress has no nginx annotations; nginx class gets WebSocket annotations.

Manual smoke render:

```bash
helm lint deploy/helm/nonoka-im
for profile in values-im values-im-bot values-im-ha values-im-bot-ha values-full values-ha values-ha-lab values-kind; do
  helm lint deploy/helm/nonoka-im -f "deploy/helm/nonoka-im/$profile.yaml"
  helm template nonoka deploy/helm/nonoka-im -n nonoka -f "deploy/helm/nonoka-im/$profile.yaml" >/dev/null
done
helm lint deploy/helm/nonoka-im \
  -f deploy/helm/nonoka-im/values-ha.yaml \
  -f deploy/helm/nonoka-im/values-ha-nginx.yaml
helm template nonoka deploy/helm/nonoka-im -n nonoka \
  -f deploy/helm/nonoka-im/values-ha.yaml \
  -f deploy/helm/nonoka-im/values-ha-nginx.yaml >/dev/null
```

## Caveats

- The chart minimum Kubernetes version is 1.27. `minDomains` requires 1.28+ and is omitted automatically on older API servers.
- The chart does not manage Kafka topics. `agentWorker.kafka.ensureTopics` owns `agent-events` creation; production should pre-create `im-messages`, `agent-events` and their DLQ/park topics with the right partition count and replication factor.
- Kafka partitions bound worker parallelism. Agent-worker replicas above the `agent-events` partition count will sit idle; bot-worker shares the same topic but uses its own consumer group.
- HPA needs metrics-server or a custom metrics adapter. Rendering an HPA does not make the cluster able to serve metrics.
- `metrics.serviceMonitor.enabled=true` only renders CRs; the Prometheus Operator CRDs must exist.
- The kind-default CNI does not enforce NetworkPolicy. Validate isolation with Calico or Cilium.
- ingress-nginx reached end of life in March 2026. `values-ha-nginx.yaml` exists only for legacy migrations; new deployments should use the Traefik default.
- The chart does not create Secrets, TLS certificates, OpenFGA stores or model definitions.
- The lab profiles are permissive and single-host. Do not present kind results as production HA or capacity evidence.

## Uninstall

```bash
helm uninstall nonoka-im --namespace im
```

The chart never creates the Secret or the external dependencies, so they are left in place. Delete a leftover migration Job manually:

```bash
kubectl -n im delete job -l app.kubernetes.io/name=nonoka-im -l app.kubernetes.io/component=migrate
```
