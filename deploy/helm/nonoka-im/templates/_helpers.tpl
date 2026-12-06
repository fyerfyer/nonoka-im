{{/*
Common name helpers. Component helpers receive a dict:
  (dict "root" $ "component" "gateway")
*/}}

{{- define "nonoka.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "nonoka.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "nonoka.componentName" -}}
{{- printf "%s-%s" (include "nonoka.fullname" .root) .component | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "nonoka.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "nonoka.selectorLabels" -}}
app.kubernetes.io/name: {{ include "nonoka.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
{{- if .component }}
app.kubernetes.io/component: {{ .component }}
{{- end }}
{{- end -}}

{{- define "nonoka.labels" -}}
{{ include "nonoka.selectorLabels" . }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ include "nonoka.chart" .root }}
{{- end -}}

{{- define "nonoka.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "nonoka.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "nonoka.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{/*
True when at least one application workload is enabled. Migration renders only
for such releases.
*/}}
{{- define "nonoka.anyComponentEnabled" -}}
{{- if or .Values.gateway.enabled .Values.msgworker.enabled .Values.agentWorker.enabled .Values.botWorker.enabled -}}
true
{{- end -}}
{{- end -}}

{{/*
Deployment replica count. With HPA enabled the Deployment follows the HPA
floor so a Helm upgrade cannot reset the workload below minReplicas.
*/}}
{{- define "nonoka.deploymentReplicas" -}}
{{- $config := .config -}}
{{- if $config.hpa.enabled -}}
{{- int $config.hpa.minReplicas -}}
{{- else -}}
{{- int $config.replicas -}}
{{- end -}}
{{- end -}}

{{/*
Effective PDB replica floor: max(replicas, hpa.minReplicas when enabled).
*/}}
{{- define "nonoka.pdbEffectiveReplicas" -}}
{{- $config := .config -}}
{{- $replicas := int $config.replicas -}}
{{- if $config.hpa.enabled -}}
{{- $minimum := int $config.hpa.minReplicas -}}
{{- if gt $minimum $replicas -}}
{{- $replicas = $minimum -}}
{{- end -}}
{{- end -}}
{{- $replicas -}}
{{- end -}}

{{/*
agent-events topic uses data.kafka.agentEventsTopic as the single source.
The worker-specific value may be set explicitly but must match.
*/}}
{{- define "nonoka.agentEventsTopic" -}}
{{- default .Values.data.kafka.agentEventsTopic .Values.agentWorker.kafka.topic -}}
{{- end -}}

{{- define "nonoka.botEventsTopic" -}}
{{- default .Values.data.kafka.agentEventsTopic .Values.botWorker.events.topic -}}
{{- end -}}

{{/*
Scheduling helpers merge global defaults with per-component values. Component
values win; nodeSelector maps are merged key by key.
*/}}
{{- define "nonoka.nodeSelector" -}}
{{- $merged := mergeOverwrite (deepCopy (default (dict) .root.Values.global.nodeSelector)) (default (dict) .component.nodeSelector) -}}
{{- if $merged -}}
{{- toYaml $merged -}}
{{- end -}}
{{- end -}}

{{- define "nonoka.tolerations" -}}
{{- $value := .component.tolerations -}}
{{- if not $value -}}
{{- $value = .root.Values.global.tolerations -}}
{{- end -}}
{{- with $value -}}
{{- toYaml . -}}
{{- end -}}
{{- end -}}

{{- define "nonoka.affinity" -}}
{{- $value := .component.affinity -}}
{{- if not $value -}}
{{- $value = .root.Values.global.affinity -}}
{{- end -}}
{{- with $value -}}
{{- toYaml . -}}
{{- end -}}
{{- end -}}

{{/*
Gateway WebSocket URL advertised to clients and other nodes.
Priority:
  1. gateway.publicUrl
  2. first Ingress host, using wss when tls is configured
  3. in-cluster Service DNS (useful for SDK workers, not browsers)
*/}}
{{- define "nonoka.gateway.clusterWsAddr" -}}
{{- $name := include "nonoka.componentName" (dict "root" . "component" "gateway") -}}
{{- printf "ws://%s.%s.svc.%s:%v/ws" $name .Release.Namespace (default "cluster.local" .Values.clusterDomain) .Values.gateway.service.port -}}
{{- end -}}

{{- define "nonoka.gateway.wsAddr" -}}
{{- if .Values.gateway.publicUrl -}}
{{- .Values.gateway.publicUrl -}}
{{- else if and .Values.gateway.ingress.enabled .Values.gateway.ingress.hosts -}}
{{- $scheme := "ws" -}}
{{- if .Values.gateway.ingress.tls -}}{{- $scheme = "wss" -}}{{- end -}}
{{- $host := (first .Values.gateway.ingress.hosts).host -}}
{{- if $host -}}
{{- printf "%s://%s/ws" $scheme $host -}}
{{- else -}}
{{- include "nonoka.gateway.clusterWsAddr" . -}}
{{- end -}}
{{- else -}}
{{- include "nonoka.gateway.clusterWsAddr" . -}}
{{- end -}}
{{- end -}}

{{/*
Shared non-secret environment. Secret material (AUTH_JWT_SECRET,
INTERNAL_PUSH_TOKEN, AGENT_WORKER_JWT_SECRET, AGENT_SECRET_KEY,
BOT_SECRET_KEY, provider keys, passwords) comes from existingSecret envFrom.
*/}}
{{- define "nonoka.commonEnv" -}}
{{- $root := . -}}
- name: NONOKA_ENV
  value: {{ $root.Values.nonokaEnv | quote }}
- name: LOG_LEVEL
  value: {{ $root.Values.logLevel | quote }}
{{- if $root.Values.observability.pprofDisabled }}
- name: OBSERVABILITY_PPROF_DISABLED
  value: "1"
{{- end }}
{{- with $root.Values.data.postgres.dsn }}
- name: POSTGRES_DSN
  value: {{ . | quote }}
{{- end }}
{{- with $root.Values.data.mongodb.uri }}
- name: MONGODB_URI
  value: {{ . | quote }}
{{- end }}
- name: MONGODB_DATABASE
  value: {{ $root.Values.data.mongodb.database | quote }}
- name: REDIS_MODE
  value: {{ $root.Values.data.redis.mode | quote }}
{{- with $root.Values.data.redis.addr }}
- name: REDIS_ADDR
  value: {{ . | quote }}
{{- end }}
{{- if $root.Values.data.redis.addrs }}
- name: REDIS_ADDRS
  value: {{ join "," $root.Values.data.redis.addrs | quote }}
{{- end }}
{{- with $root.Values.data.redis.username }}
- name: REDIS_USERNAME
  value: {{ . | quote }}
{{- end }}
{{- with $root.Values.data.redis.password }}
- name: REDIS_PASSWORD
  value: {{ . | quote }}
{{- end }}
- name: REDIS_DB
  value: {{ $root.Values.data.redis.db | quote }}
{{- with $root.Values.data.redis.masterName }}
- name: REDIS_MASTER_NAME
  value: {{ . | quote }}
{{- end }}
{{- with $root.Values.data.kafka.brokers }}
- name: KAFKA_BROKERS
  value: {{ . | quote }}
{{- end }}
- name: KAFKA_TOPIC
  value: {{ $root.Values.data.kafka.topic | quote }}
- name: KAFKA_CONSUMER_GROUP
  value: {{ $root.Values.data.kafka.consumerGroup | quote }}
- name: KAFKA_REPLICATION_FACTOR
  value: {{ $root.Values.data.kafka.replicationFactor | quote }}
{{- with $root.Values.openfga.apiUrl }}
- name: OPENFGA_API_URL
  value: {{ . | quote }}
{{- end }}
- name: OPENFGA_AUTO_BOOTSTRAP
  value: {{ $root.Values.openfga.autoBootstrap | quote }}
{{- with $root.Values.openfga.storeId }}
- name: OPENFGA_STORE_ID
  value: {{ . | quote }}
{{- end }}
{{- with $root.Values.openfga.modelId }}
- name: OPENFGA_MODEL_ID
  value: {{ . | quote }}
{{- end }}
{{- with $root.Values.openfga.storeName }}
- name: OPENFGA_STORE_NAME
  value: {{ . | quote }}
{{- end }}
{{- with $root.Values.openfga.apiToken }}
- name: OPENFGA_API_TOKEN
  value: {{ . | quote }}
{{- end }}
{{- end -}}

{{/*
Render topologySpreadConstraints[]. A labelSelector matching the workload is
added unless the user supplied one explicitly.
*/}}
{{- define "nonoka.topologySpreadConstraints" -}}
{{- $root := .root -}}
{{- $component := .component -}}
{{- $selector := include "nonoka.selectorLabels" (dict "root" $root "component" $component) | fromYaml -}}
{{- range .constraints -}}
{{- $constraint := deepCopy . -}}
{{- if and (hasKey $constraint "minDomains") (semverCompare "<1.28-0" $root.Capabilities.KubeVersion.Version) -}}
{{- $constraint = omit $constraint "minDomains" -}}
{{- end -}}
{{- if not (hasKey $constraint "labelSelector") -}}
{{- $_ := set $constraint "labelSelector" (dict "matchLabels" $selector) -}}
{{- end -}}
{{- toYaml (list $constraint) }}
{{- end -}}
{{- end -}}

{{/*
Render a NetworkPolicyPeer podSelector. Kubernetes expects a LabelSelector
(matchLabels/matchExpressions). Accept both the full selector shape and the
common bare label map, wrapping bare labels in matchLabels so they are not
silently dropped by the API server.
*/}}
{{- define "nonoka.labelSelector" -}}
{{- $selector := .selector -}}
{{- if not $selector -}}
{}
{{- else if not (kindIs "map" $selector) -}}
{}
{{- else if or (hasKey $selector "matchLabels") (hasKey $selector "matchExpressions") -}}
{{- toYaml $selector -}}
{{- else -}}
matchLabels:
{{- toYaml $selector | nindent 2 }}
{{- end -}}
{{- end -}}

{{/*
Kubelet probes originate from the node, outside the pod network. Allow the
configured probe CIDRs on the component's probe/metrics ports.
*/}}
{{- define "nonoka.networkPolicyProbeIngress" -}}
{{- $root := .root -}}
{{- with $root.Values.networkPolicy.probeCIDRs }}
- from:
    {{- range . }}
    - ipBlock:
        cidr: {{ . | quote }}
    {{- end }}
  ports:
    {{- range $.ports }}
    - protocol: TCP
      port: {{ . }}
    {{- end }}
{{- end }}
{{- end -}}
