# nonoka-im Helm chart

Self-contained Helm chart for the nonoka-im server processes. It installs four workloads and one migration Job:

| Workload | Binary | Ports | Purpose |
| --- | --- | --- | --- |
| gateway | `/app/nonoka-im` | HTTP/WS `8000`, gRPC `9002`, metrics on `8000` | HTTP API, WebSocket gateway, internal PushService |
| msgworker | `/app/msgworker` | health + metrics `18001` | Kafka `im-messages` consumer, persistence, fan-out |
| agent-worker | `/app/agent-worker` | health `8090`, metrics `8091` | Kafka `agent-events` consumer and AI run executor |
| bot-worker | `/app/bot-worker` | health `8092`, metrics `8093` | External bot webhook delivery |

The chart does **not** include the Next.js web frontend and does **not** install PostgreSQL, Redis, MongoDB, Kafka or OpenFGA. There are no dependency charts; all dependencies are external.

## Prerequisites

- Kubernetes 1.27 or newer (the PDB uses `unhealthyPodEvictionPolicy`).
- Helm 3 or Helm 4.
- An existing image containing all five binaries. The default image is `nonoka-im:dev`.
- Reachable PostgreSQL, Redis, MongoDB, Kafka and OpenFGA endpoints.
- A pre-created Secret with the application secrets. The chart never creates a Secret.
- An ingress controller (optional) and Prometheus Operator CRDs (optional).

No RBAC objects are created. All workloads share one ServiceAccount with `automountServiceAccountToken: false`.

## Install

Create the namespace and Secret first (the example below is intentionally incomplete; add provider keys and optional passwords as needed):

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
  --from-literal=KAFKA_BROKERS="<broker-1>:9092,<broker-2>:9092,<broker-3>:9092"
```

Install or upgrade:

```bash
helm upgrade --install nonoka-im deploy/helm/nonoka-im \
  --namespace im --create-namespace \
  --set existingSecret=nonoka-im-secrets \
  --wait --timeout 15m
```

The pre-install/pre-upgrade migration hook runs before the Deployments roll. If the database is not reachable or the migration fails, Helm fails the release. Application pods always run with `DB_MIGRATE=off`; only the hook Job sets `DB_MIGRATE=on`.

Changing `existingSecret` contents does not change the pod template, so it does not trigger a rollout. After rotating a secret in place, restart the consumers explicitly:

```bash
kubectl -n im rollout restart deployment -l app.kubernetes.io/name=nonoka-im
```

The chart defaults to `NONOKA_ENV=production`. The gateway will refuse to start with a demo/weak `AUTH_JWT_SECRET`, empty `allowed_origins`, a weak `INTERNAL_PUSH_TOKEN`, or unprotected pprof. `observability.pprofDisabled: true` is the safe default.

## Required Secret keys

The existing Secret is attached with `envFrom` to every workload and to the migration Job. Explicit environment variables rendered from values take precedence over the same key in `envFrom`.

| Key | Required by | Notes |
| --- | --- | --- |
| `AUTH_JWT_SECRET` | gateway | Random 32+ bytes. Overrides `auth.jwt_secret` in the ConfigMap. |
| `INTERNAL_PUSH_TOKEN` | gateway, msgworker, agent-worker | Random 32+ bytes. All processes must share it. |
| `AGENT_WORKER_JWT_SECRET` | gateway, agent-worker | Agent-to-IM JWT signing key, 32+ bytes. |
| `AGENT_SECRET_KEY` | gateway, agent-worker | Credential sealing key, 32+ bytes. Keep stable across upgrades. |
| `BOT_SECRET_KEY` | gateway, bot-worker | Bot token/webhook sealing key. Falls back to `AGENT_SECRET_KEY` for bot-worker. |
| `OPENFGA_API_TOKEN` | all processes using OpenFGA | Optional only when OpenFGA runs without auth. |
| `POSTGRES_DSN` | gateway, msgworker, agent-worker, bot-worker, migration | Used when `data.postgres.dsn` is empty. |
| `MONGODB_URI` | gateway, msgworker, agent-worker, bot-worker | Used when `data.mongodb.uri` is empty. |
| `REDIS_ADDR` / `REDIS_ADDRS` / `REDIS_PASSWORD` / `REDIS_USERNAME` | gateway, msgworker, agent-worker, bot-worker | Used when the corresponding `data.redis.*` value is empty. |
| `KAFKA_BROKERS` | gateway, msgworker, agent-worker, bot-worker | Used when `data.kafka.brokers` is empty. |
| `OPENFGA_API_URL`, `OPENFGA_STORE_ID`, `OPENFGA_MODEL_ID` | gateway, agent-worker, bot-worker | May live in the Secret or in `openfga.*` values. |
| `DEEPSEEK_API_KEY` (or any provider key named by `model_catalog.key_ref`) | gateway admin, agent-worker | Provider keys are never read from YAML. |
| `MEDIA_URL_SECRET` | gateway | Optional; falls back to `AGENT_SECRET_KEY`. |
| `OBSERVABILITY_PPROF_TOKEN`, `OBSERVABILITY_METRICS_TOKEN` | gateway, workers | Optional when pprof is disabled and `/metrics` is not protected. |

`data.postgres.dsn`, `data.mongodb.uri`, `data.redis.password`, etc. are conveniences for lab installs. Prefer the Secret for production. Secret contents from `existingSecret` never enter rendered manifests, but anything you put in a values file (including `data.*` passwords) is part of the Helm release and should be treated as non-confidential.

## Values

Main non-secret value groups:

| Key | Description |
| --- | --- |
| `image.repository`, `image.tag`, `image.pullPolicy` | Shared image for all five binaries. Empty `tag` uses `Chart.appVersion` (`dev`). |
| `existingSecret` | Secret name attached with `envFrom`. Default `nonoka-im-secrets`. |
| `nonokaEnv`, `logLevel` | `NONOKA_ENV` and `LOG_LEVEL`. Default `production` / `info`. |
| `openfga.*` | `OPENFGA_API_URL`, auto-bootstrap flag and store/model ids. |
| `data.*` | Non-secret endpoint env overlay: PostgreSQL DSN, MongoDB, Redis, Kafka, topics. |
| `config.<component>` | Deep YAML override merged over `files/<component>.yaml`. |
| `gateway.*`, `msgworker.*`, `agentWorker.*`, `botWorker.*` | Replicas, ports, probes, resources, scheduling, PDB, HPA and workload-specific env. |
| `networkPolicy.*` | Default-deny policies and allow-list configuration. |
| `migration.*` | Hook Job limits and resources. |
| `metrics.*` | Prometheus pod annotations and optional ServiceMonitor. |

`config` keys are camelCase even though the rendered ConfigMap keys and binary names use hyphens:

```yaml
config:
  gateway:
    gateway:
      allowed_origins:
        - https://im.example.com
  msgworker:
    search:
      enabled: false
  agentWorker:
    search:
      enabled: false
```

The base files are `files/gateway.yaml`, `files/msgworker.yaml`, `files/agent-worker.yaml` and `files/bot-worker.yaml`. They deliberately leave data endpoints and secrets empty. The ConfigMap is mounted read-only as a directory at `/etc/nonoka/<component>/`; the command passes the exact `/etc/nonoka/<component>/<file>.yaml` path to `-conf` so the Kratos file source cannot merge unrelated overlay files.

A checksum of the rendered ConfigMap is added to every pod template. Any ConfigMap change triggers a rolling update even though the ConfigMap is mounted as a volume.

## Gateway addresses

`GATEWAY_WS_ADDR` is derived in this order:

1. `gateway.publicUrl`, verbatim (for example `wss://im.example.com/ws`).
2. The first `gateway.ingress.hosts[].host`, using `wss://` when `gateway.ingress.tls` is non-empty and `ws://` otherwise. The path is `/ws`.
3. The in-cluster Service DNS name `ws://<fullname>-gateway.<namespace>.svc.<clusterDomain>:8000/ws`. This is useful for SDK clients inside the cluster, not for browsers.

`GATEWAY_NODE_ID` is the pod name (`POD_NAME` through the downward API), `GATEWAY_GRPC_ADDR` is the pod IP plus port 9002, and `GATEWAY_WS_ADDR` is the shared public URL. `TRUST_PROXY_HEADERS=true` is added when the Ingress is enabled. The gRPC Service is headless (`clusterIP: None`) so each gateway pod is directly addressable; it is not exposed through the Ingress.

msgworker and agent-worker dial `<fullname>-gateway-grpc:9002` by default. agent-worker calls the gateway HTTP Service at `http://<fullname>-gateway:8000`. Override `msgworker.gatewayGrpcAddr` or `agentWorker.gatewayGrpcAddr` / `agentWorker.imHttpUrl` if the Services are renamed or fronted by another proxy.

## Probes, rollout and termination

All workloads use the same probe shape, with per-workload paths, periods, timeouts and failure thresholds in values:

- `startupProbe` and `livenessProbe`: `GET /healthz`.
- `readinessProbe`: `GET /readyz`.
- Gateway probes use port `http` (8000); msgworker uses its single `metrics` port (18001); agent-worker and bot-worker use their `health` port.
- Gateway readiness checks Redis only. It intentionally does not use connection count: a busy gateway must stay in the Service.
- Worker readiness checks the consumer and storage dependencies implemented by each binary.

Deployments use `RollingUpdate` with `maxUnavailable: 0`, `maxSurge: 1` and `minReadySeconds: 10`. `terminationGracePeriodSeconds` is 60. The gateway preStop hook sleeps 10 seconds before SIGTERM so the ingress controller can stop sending new connections while the process stops advertising itself and drains WebSockets. Workers sleep 5 seconds by default. Set `preStopSleepSeconds: 0` to disable a sleep.

All containers run as non-root with a read-only root filesystem, no privilege escalation, all capabilities dropped and `seccompProfile: RuntimeDefault`. An `emptyDir` is mounted at `/tmp`; the rest of the root filesystem is read-only.

## Migration semantics

The migration Job is a Helm hook:

- events: `pre-install,pre-upgrade`
- weight: `0`
- delete policy: `before-hook-creation`
- `restartPolicy: Never`, `backoffLimit: 2`, `activeDeadlineSeconds: 600`
- command: `/app/nonoka-migrate`
- same image and security context as the workloads
- the namespace `default` ServiceAccount with token automount disabled (pre-install hooks run before the chart ServiceAccount exists; the job only needs PostgreSQL)
- `envFrom` the existing Secret and explicit `DB_MIGRATE=on`

The hook runs before the new application pods are created. Use expand/contract migrations:

1. Ship additive schema changes (new nullable columns, new tables, new indexes) with the old code still running.
2. Roll out code that writes and reads the new shape.
3. Remove old columns/tables in a later release after the previous version is no longer running.

The migration runner has no automatic down migrations. A `helm rollback` only changes the application image/config; it does not reverse schema changes. Back up the database before a release with destructive DDL, and prefer separate review/approval for contract steps. Do not run migrations through a transaction-pooling PgBouncer; the runner needs session-level advisory locks. If the hook fails, fix the database or migration, then rerun `helm upgrade`; the Job is replaced on the next attempt.

## PDB, HPA and topology spread

- PDBs are rendered only when `<workload>.pdb.enabled` is true and the workload has more than one replica. `values-ha.yaml` enables `maxUnavailable: 1` and `unhealthyPodEvictionPolicy: AlwaysAllow` for all four workloads.
- HPA uses `autoscaling/v2`. When `<workload>.hpa.metrics` is empty, the chart targets CPU utilization. Set `metrics` to arbitrary `autoscaling/v2` metrics to use a custom gateway connection metric. The default behavior scales up quickly and scales down slowly (300-second stabilization, at most one pod per 120 seconds).

  ```yaml
  gateway:
    hpa:
      enabled: true
      metrics:
        - type: Pods
          pods:
            metric:
              name: nonoka_gateway_active_connections
            target:
              type: AverageValue
              averageValue: "5000"
  ```

- `values-ha.yaml` enables HPA for gateway (2-6) and msgworker (3-12). HPA is also available for agent-worker and bot-worker but disabled by default.
- Every component accepts `topologySpreadConstraints`. The chart injects a `labelSelector` for that workload if one is omitted. `values-ha.yaml` uses `kubernetes.io/hostname` with `DoNotSchedule`; `values-kind.yaml` uses `ScheduleAnyway`.

## NetworkPolicy

`networkPolicy.enabled=true` renders one policy per workload with `policyTypes: [Ingress, Egress]`:

- Ingress is default-deny. Allowed ingress is:
  - gateway HTTP from the ingress controller namespace (only when Ingress is enabled);
  - gateway HTTP/gRPC and worker health/metrics from the release namespace;
  - worker health/metrics and gateway metrics from the monitoring namespace.
- Egress is default-deny. Allowed egress is:
  - DNS to `kube-system` on UDP/TCP 53;
  - all ports to the release namespace (or `networkPolicy.egress.appNamespace`);
  - TCP to `dataCIDRs` on `dataPorts` for external data services;
  - TCP 443 to `httpsCIDRs` for provider APIs, MCP servers and HTTPS webhooks.

Set `allowAllEgress: true` only when another layer enforces egress policy. Set `dataCIDRs` to your cluster/VPC or managed-service ranges. `values-ha.yaml` uses RFC1918 ranges as a starting point.

The Kind-default CNI (`kindnet`) does not enforce NetworkPolicy. The objects are still rendered and are useful when the lab cluster uses Calico or Cilium, but they have no effect under plain kindnet. Also, some CNIs handle kubelet probe traffic (which originates on the node) differently; if probes fail after enabling policy, allow the node/host CIDR for the probe ports or verify the CNI's host-traffic behavior.

## Ingress

The optional gateway Ingress is nginx-compatible and includes WebSocket-safe defaults:

- `proxy-read-timeout: 3600`
- `proxy-send-timeout: 3600`
- `proxy-buffering: off`
- `proxy-request-buffering: off`
- `proxy-body-size: 12m`

No session affinity is configured. Each WebSocket connection is handled by the gateway that accepted it; cross-node pushes go through Redis routing and the gRPC PushService. New connections may land on any gateway. Override `gateway.ingress.annotations` if your controller uses different annotation names. TLS is configured with `gateway.ingress.tls`; the chart does not issue certificates.

## Observability

Pod annotations are enabled by default: `prometheus.io/scrape=true`, `prometheus.io/path=/metrics`, and the workload's metrics port. `metrics.serviceMonitor.enabled=true` renders one ServiceMonitor per workload; this requires the Prometheus Operator CRDs and is disabled by default. Set `metrics.serviceMonitor.labels` to match your Prometheus selector. Probe endpoints (`/healthz`, `/readyz`) are not exposed as scrape targets.

## HA values

`values-ha.yaml` is an overlay, not a complete production environment:

- gateway 2 replicas, msgworker 3, agent-worker 2, bot-worker 2;
- `NONOKA_ENV=production`, OpenFGA auto-bootstrap disabled; supply the pinned store/model IDs through the existing Secret or `--set openfga.storeId/modelId`;
- PDBs enabled with `maxUnavailable: 1` and `AlwaysAllow`;
- HPA for gateway (2-6) and msgworker (3-12), CPU based, slow scale-down;
- NetworkPolicy enabled;
- Ingress enabled with `nonoka.example.com` and `nonoka-im-tls` placeholders;
- hostname topology spread with `DoNotSchedule`.

Replace the host/TLS placeholders, the gateway `allowed_origins`/`cors_origins`, and provide the OpenFGA endpoint plus pinned store/model ids through the Secret or explicit values. Provide the database endpoints through the Secret or `data.*`. If the data services are outside the release namespace, populate `networkPolicy.egress.dataCIDRs`. The `dataCIDRs` RFC1918 defaults are a starting point, not a guarantee for every managed service. With `DoNotSchedule`, pods stay Pending when there are fewer schedulable nodes than replicas; either size the node pool accordingly or relax the constraint to `ScheduleAnyway`.

## Kind / lab values

`values-kind.yaml` is tuned for a single-broker Kind lab:

- image `nonoka-im:dev`, `IfNotPresent`;
- gateway 2, msgworker 2, agent-worker 1, bot-worker 1;
- gateway Service `NodePort` 30080; public URL `ws://127.0.0.1:18000/ws` (the cluster maps host 18000 to node port 30080);
- Ingress, HPA and NetworkPolicy disabled;
- topology spread `ScheduleAnyway`;
- in-cluster endpoints `postgres`, `redis`, `mongo`, `kafka`, `openfga` (ports 5432, 6379, 27017, 9092, 8080);
- `NONOKA_ENV=production`, OpenFGA auto-bootstrap false; the script supplies the store/model ids;
- search disabled and `AGENT_FAKE_RUNTIME=true`;
- high auth rate limits, bcrypt cost 4, relaxed gateway admission limits;
- `KAFKA_ENSURE_TOPICS=true`, `KAFKA_STRICT_PARTITIONS=false`, `KAFKA_REPLICATION_FACTOR=1` and the agent equivalent, suitable for one broker.

The lab script must create `nonoka-im-secrets`, create the OpenFGA store/model, and pass the ids:

```bash
helm upgrade --install nonoka deploy/helm/nonoka-im \
  -f deploy/helm/nonoka-im/values-kind.yaml \
  --set-string openfga.storeId="$OPENFGA_STORE_ID" \
  --set-string openfga.modelId="$OPENFGA_MODEL_ID"
```

The lab is intentionally permissive (fake model runtime, high rate limits, low bcrypt cost, NodePort, single-broker replication). Do not reuse it as a production overlay.

## Uninstall

```bash
helm uninstall nonoka-im --namespace im
```

The chart never creates the Secret or the external dependencies, so they are left in place. Hook Jobs are not release-managed after execution; delete the migration Job manually if it remains:

```bash
kubectl -n im delete job -l app.kubernetes.io/name=nonoka-im -l app.kubernetes.io/component=migrate
```

## Validation

The chart is expected to pass both Helm 3 and Helm 4:

```bash
helm lint deploy/helm/nonoka-im
helm lint deploy/helm/nonoka-im -f deploy/helm/nonoka-im/values-ha.yaml
helm lint deploy/helm/nonoka-im -f deploy/helm/nonoka-im/values-kind.yaml

helm template nonoka deploy/helm/nonoka-im --set existingSecret=nonoka-im-secrets
helm template nonoka deploy/helm/nonoka-im -f deploy/helm/nonoka-im/values-ha.yaml --set existingSecret=nonoka-im-secrets
helm template nonoka deploy/helm/nonoka-im -f deploy/helm/nonoka-im/values-kind.yaml --set existingSecret=nonoka-im-secrets
```

## Caveats

- The chart does not manage Kafka topics. Set `data.kafka.ensureTopics=true` only if the broker allows topic creation and the requested replication factor matches the cluster; otherwise pre-create `im-messages`, `agent-events` and their DLQ/park topics with the right partition count and replication factor.
- Kafka partitions bound worker parallelism. `msgworker` can exceed the partition count only if its keyed dispatcher allows it; agent-worker replicas above the `agent-events` partition count will sit idle.
- `values-kind.yaml` keeps `NONOKA_ENV=production`; therefore the Secret must contain strong values even though other lab settings are relaxed.
- OpenFGA auto-bootstrap is disabled in both overlays. A missing store/model id is a startup failure, not a silent fallback.
- The gateway readiness endpoint checks Redis availability only. A gateway can be ready while another dependency is degraded; use the HTTP 5xx rate, Kafka lag and worker readiness for broader alerting.
