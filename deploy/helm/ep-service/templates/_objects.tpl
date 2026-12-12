{{/* Service (ClusterIP) + headless twin (Envoy STRICT_DNS resolves every pod, step 5). */}}
{{- define "ep-service.service" -}}
{{- $root := .root }}{{ $w := .w }}{{ $v := $root.Values -}}
apiVersion: v1
kind: Service
metadata:
  name: {{ $w.name }}
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
    eventpulse.io/metrics: "true"
spec:
  selector:
    {{- include "ep-service.selector" (dict "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
  ports:
    - { name: http, port: {{ $v.port }}, targetPort: http }
{{- if $v.service.headless }}
---
apiVersion: v1
kind: Service
metadata:
  name: {{ $w.name }}-headless
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
spec:
  clusterIP: None
  selector:
    {{- include "ep-service.selector" (dict "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
  ports:
    - { name: http, port: {{ $v.port }}, targetPort: http }
{{- end }}
{{- end -}}

{{/* PodDisruptionBudget: maxUnavailable 1 (never 0: it would block drains; the validator refuses it). */}}
{{- define "ep-service.pdb" -}}
{{- $root := .root }}{{ $w := .w -}}
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: {{ $w.name }}
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
spec:
  maxUnavailable: {{ $root.Values.pdb.maxUnavailable }}
  unhealthyPodEvictionPolicy: AlwaysAllow
  selector:
    matchLabels:
      {{- include "ep-service.selector" (dict "name" (include "ep-service.name" $root) "role" $w.role) | nindent 6 }}
{{- end -}}

{{- define "ep-service.serviceMonitor" -}}
{{- $root := .root }}{{ $w := .w -}}
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: {{ $w.name }}
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
spec:
  selector:
    matchLabels:
      {{- include "ep-service.selector" (dict "name" (include "ep-service.name" $root) "role" $w.role) | nindent 6 }}
      eventpulse.io/metrics: "true"
  endpoints:
    - port: http
      path: /metrics
      interval: {{ $root.Values.serviceMonitor.interval }}
      # the scrape adds namespace and pod (docs/design/observability.md: labels added at scrape time)
      relabelings:
        - { sourceLabels: [__meta_kubernetes_pod_name], targetLabel: pod }
{{- end -}}

{{/*
NetworkPolicy: ingress to the service port only from Prometheus (metrics), Envoy (APIs, step 5) and the peers its
values list; egress to DNS, the data plane, the collector, and what its values add. The namespace default-deny is
in ep-cluster.
*/}}
{{- define "ep-service.networkPolicy" -}}
{{- $root := .root }}{{ $w := .w }}{{ $v := $root.Values }}{{ $np := $v.networkPolicy -}}
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ $w.name }}
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
spec:
  podSelector:
    matchLabels:
      {{- include "ep-service.selector" (dict "name" (include "ep-service.name" $root) "role" $w.role) | nindent 6 }}
  policyTypes: [Ingress, Egress]
  ingress:
    - from:
        - namespaceSelector:
            matchLabels: { kubernetes.io/metadata.name: {{ $np.observabilityNamespace }} }
      ports:
        - { port: http }
    {{- if or $np.fromEnvoy $np.from }}
    - from:
        {{- if $np.fromEnvoy }}
        - podSelector:
            matchLabels: { app.kubernetes.io/name: envoy }
        {{- end }}
        {{- range $np.from }}
        - podSelector:
            matchLabels: { app.kubernetes.io/name: {{ . }} }
        {{- end }}
      ports:
        - { port: http }
    {{- end }}
  egress:
    - to:
        - namespaceSelector: {}
          podSelector:
            matchLabels: { k8s-app: kube-dns }
      ports:
        - { port: 53, protocol: UDP }
        - { port: 53, protocol: TCP }
    - to:
        - namespaceSelector:
            matchLabels: { kubernetes.io/metadata.name: {{ $np.dataNamespace }} }
    - to:
        - namespaceSelector:
            matchLabels: { kubernetes.io/metadata.name: {{ $np.observabilityNamespace }} }
      ports:
        - { port: 4317 }
    {{- range $np.to }}
    - to:
        - podSelector:
            matchLabels: { app.kubernetes.io/name: {{ . }} }
    {{- end }}
    {{- with $np.extraEgress }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
{{- end -}}

{{/*
Step 6a (S7-F4): HPA on CPU (autoscaling/v2), target = utilization of the CPU request, behavior from values (up fast,
down slow: docs/design/autoscaling.md).
*/}}
{{- define "ep-service.hpa" -}}
{{- $root := .root }}{{ $w := .w }}{{ $h := $root.Values.autoscaling.hpa -}}
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: {{ $w.name }}
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
spec:
  scaleTargetRef: { apiVersion: apps/v1, kind: Deployment, name: {{ $w.name }} }
  minReplicas: {{ $h.minReplicas }}
  maxReplicas: {{ $h.maxReplicas }}
  metrics:
    - type: Resource
      resource:
        name: cpu
        target: { type: Utilization, averageUtilization: {{ $h.targetCPUUtilization }} }
  {{- with $h.behavior }}
  behavior:
    {{- toYaml . | nindent 4 }}
  {{- end }}
{{- end -}}

{{/* The keda settings of a workload: autoscaling.keda, then its role's keda over it. */}}
{{- define "ep-service.kedaFor" -}}
{{- $v := .root.Values -}}
{{- $role := dict -}}
{{- if .w.role }}{{ $role = (index $v.roles .w.role).keda | default dict }}{{ end -}}
{{- include "ep-service.merge" (dict "base" $v.autoscaling.keda "over" $role) -}}
{{- end -}}

{{/* The partitions of the topic a workload's ScaledObject reads (kafka.topics, else consumer.partitions); 0 = unknown. */}}
{{- define "ep-service.topicPartitions" -}}
{{- $v := .root.Values -}}
{{- $t := index ($v.kafka.topics | default dict) .topic | default dict -}}
{{- $t.partitions | default $v.consumer.partitions | default 0 | int -}}
{{- end -}}

{{/*
Step 6b (S7-F4): KEDA ScaledObject on the consumer group's lag (Kafka scaler, KEDA 2.21). maxReplicaCount = the topic's
partitions unless set lower; higher fails the render (an extra consumer would sit idle). Scale-down through the HPA
behavior (stabilization 300 s, one pod a minute) plus KEDA's cooldown.
*/}}
{{- define "ep-service.scaledObject" -}}
{{- $root := .root }}{{ $w := .w }}{{ $k := include "ep-service.kedaFor" . | fromYaml -}}
{{- $name := include "ep-service.name" $root -}}
{{- if not (and $k.topic $k.consumerGroup $k.bootstrapServers) -}}
{{- fail (printf "%s: autoscaling.keda needs topic, consumerGroup and bootstrapServers" $w.name) -}}
{{- end -}}
{{- $parts := include "ep-service.topicPartitions" (dict "root" $root "topic" $k.topic) | int -}}
{{- if eq $parts 0 -}}
{{- fail (printf "%s: the partitions of %s are unknown (kafka.topics or consumer.partitions): maxReplicaCount cannot be bounded" $w.name $k.topic) -}}
{{- end -}}
{{- $max := int ($k.maxReplicas | default 0) -}}
{{- if gt $max $parts -}}
{{- fail (printf "%s: maxReplicaCount %d exceeds the %d partitions of %s: a consumer beyond the partitions gets none and sits idle (set it to at most %d, or 0 = the partitions)" $w.name $max $parts $k.topic $parts) -}}
{{- end -}}
{{- if eq $max 0 }}{{ $max = $parts }}{{ end -}}
{{- if gt (int $k.minReplicas) $max -}}
{{- fail (printf "%s: minReplicaCount %d exceeds maxReplicaCount %d" $w.name (int $k.minReplicas) $max) -}}
{{- end -}}
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: {{ $w.name }}
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" $name "role" $w.role) | nindent 4 }}
  {{- if not (kindIs "invalid" $k.pausedReplicas) }}
  annotations:
    autoscaling.keda.sh/paused-replicas: {{ $k.pausedReplicas | int | quote }}
  {{- end }}
spec:
  scaleTargetRef: { name: {{ $w.name }} }
  minReplicaCount: {{ $k.minReplicas }}
  maxReplicaCount: {{ $max }}
  pollingInterval: {{ $k.pollingInterval }}
  cooldownPeriod: {{ $k.cooldownPeriod }}
  {{- with $k.behavior }}
  advanced:
    horizontalPodAutoscalerConfig:
      behavior:
        {{- toYaml . | nindent 8 }}
  {{- end }}
  triggers:
    - type: kafka
      name: lag
      metadata:
        bootstrapServers: {{ $k.bootstrapServers | quote }}
        consumerGroup: {{ $k.consumerGroup | quote }}
        topic: {{ $k.topic | quote }}
        lagThreshold: {{ $k.lagThreshold | toString | quote }}
        activationLagThreshold: {{ $k.activationLagThreshold | toString | quote }}
        offsetResetPolicy: {{ $k.offsetResetPolicy | quote }}
        allowIdleConsumers: {{ $k.allowIdleConsumers | toString | quote }}
        limitToPartitionsWithLag: {{ $k.limitToPartitionsWithLag | toString | quote }}
      {{- with $k.authenticationRef }}
      authenticationRef: { name: {{ . }} }
      {{- end }}
{{- end -}}

{{/* A workload scaled by something (HPA or KEDA): its Deployment leaves replicas to the autoscaler. */}}
{{- define "ep-service.autoscaled" -}}
{{- $k := include "ep-service.kedaFor" . | fromYaml -}}
{{- if or .root.Values.autoscaling.hpa.enabled $k.enabled }}true{{ end -}}
{{- end -}}

{{- define "ep-service.prometheusRule" -}}
{{- $root := . -}}
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: {{ include "ep-service.name" $root }}
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root)) | nindent 4 }}
spec:
  groups:
    {{- toYaml $root.Values.prometheusRules | nindent 4 }}
{{- end -}}

{{/* Everything a service chart renders. */}}
{{- define "ep-service.all" -}}
{{- $_ := set . "Values" (include "ep-service.merge" (dict "base" (include "ep-service.defaults" . | fromYaml) "over" .Values) | fromYaml) -}}
{{- include "ep-service.validate" . -}}
{{- $root := . -}}
{{- range $w := (include "ep-service.workloads" . | fromYamlArray) }}
---
{{ include "ep-service.deployment" (dict "root" $root "w" $w) }}
{{- if $root.Values.service.enabled }}
---
{{ include "ep-service.service" (dict "root" $root "w" $w) }}
{{- end }}
{{- if $root.Values.pdb.enabled }}
---
{{ include "ep-service.pdb" (dict "root" $root "w" $w) }}
{{- end }}
{{- if and $root.Values.serviceMonitor.enabled $root.Values.service.enabled }}
---
{{ include "ep-service.serviceMonitor" (dict "root" $root "w" $w) }}
{{- end }}
{{- if $root.Values.networkPolicy.enabled }}
---
{{ include "ep-service.networkPolicy" (dict "root" $root "w" $w) }}
{{- end }}
{{- if $root.Values.autoscaling.hpa.enabled }}
---
{{ include "ep-service.hpa" (dict "root" $root "w" $w) }}
{{- end }}
{{- if (include "ep-service.kedaFor" (dict "root" $root "w" $w) | fromYaml).enabled }}
---
{{ include "ep-service.scaledObject" (dict "root" $root "w" $w) }}
{{- end }}
{{- end }}
{{- if .Values.prometheusRules }}
---
{{ include "ep-service.prometheusRule" . }}
{{- end }}
{{- end -}}
