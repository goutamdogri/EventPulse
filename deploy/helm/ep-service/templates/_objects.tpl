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

{{/* Autoscaling stubs: the HPA is filled in by step 6a, the ScaledObject (Kafka lag) by step 6b. */}}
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

{{- define "ep-service.scaledObject" -}}
{{- $root := .root }}{{ $w := .w }}{{ $k := $root.Values.autoscaling.keda -}}
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: {{ $w.name }}
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
spec:
  scaleTargetRef: { name: {{ $w.name }} }
  minReplicaCount: {{ $k.minReplicas }}
  maxReplicaCount: {{ $k.maxReplicas }}
  pollingInterval: {{ $k.pollingInterval }}
  cooldownPeriod: {{ $k.cooldownPeriod }}
  triggers:
    - type: kafka
      metadata:
        bootstrapServers: {{ $k.bootstrapServers | quote }}
        consumerGroup: {{ $k.consumerGroup | quote }}
        topic: {{ $k.topic | quote }}
        lagThreshold: {{ $k.lagThreshold | quote }}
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
{{- if $root.Values.autoscaling.keda.enabled }}
---
{{ include "ep-service.scaledObject" (dict "root" $root "w" $w) }}
{{- end }}
{{- end }}
{{- if .Values.prometheusRules }}
---
{{ include "ep-service.prometheusRule" . }}
{{- end }}
{{- end -}}
