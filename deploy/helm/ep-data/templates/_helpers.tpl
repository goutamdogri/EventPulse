{{/* Common labels. */}}
{{- define "ep-data.labels" -}}
app.kubernetes.io/part-of: eventpulse
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ .root.Chart.Name }}-{{ .root.Chart.Version }}
app.kubernetes.io/name: {{ .name }}
app.kubernetes.io/component: {{ .component | default "data" }}
{{- end -}}

{{- define "ep-data.selector" -}}
app.kubernetes.io/part-of: eventpulse
app.kubernetes.io/name: {{ .name }}
{{- end -}}

{{/*
A system that runs outside the cluster: a Service of the same name, so clients never change.
  ExternalName for a DNS name; a selector-less Service + EndpointSlice for an IP address.
Usage: include "ep-data.external" (dict "root" $ "name" "clickhouse" "ext" .Values.clickhouse.external "ports" (list (dict "name" "http" "port" 8123)))
*/}}
{{- define "ep-data.external" -}}
{{- $ip := regexMatch "^[0-9]+\\.[0-9]+\\.[0-9]+\\.[0-9]+$" .ext.host -}}
{{- if not .ext.host }}{{ fail (printf "%s: external.enabled needs external.host" .name) }}{{ end }}
apiVersion: v1
kind: Service
metadata:
  name: {{ .name }}
  labels:
    {{- include "ep-data.labels" (dict "root" .root "name" .name "component" "external") | nindent 4 }}
  annotations:
    eventpulse.io/external: {{ .ext.host | quote }}
spec:
  {{- if $ip }}
  ports:
    {{- range .ports }}
    - name: {{ .name }}
      port: {{ .port }}
      targetPort: {{ $.ext.port | default .port }}
    {{- end }}
  {{- else }}
  type: ExternalName
  externalName: {{ .ext.host }}
  {{- end }}
{{- if $ip }}
---
apiVersion: discovery.k8s.io/v1
kind: EndpointSlice
metadata:
  name: {{ .name }}-external
  labels:
    kubernetes.io/service-name: {{ .name }}
    {{- include "ep-data.labels" (dict "root" .root "name" .name "component" "external") | nindent 4 }}
addressType: IPv4
ports:
  {{- range .ports }}
  - name: {{ .name }}
    port: {{ $.ext.port | default .port }}
    protocol: TCP
  {{- end }}
endpoints:
  - addresses: [{{ .ext.host | quote }}]
{{- end }}
{{- end -}}

{{/* A ServiceMonitor on the "metrics" port of the Services labelled app.kubernetes.io/name=<name>. */}}
{{- define "ep-data.serviceMonitor" -}}
{{- if .root.Values.monitoring.enabled }}
---
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: {{ .name }}
  labels:
    {{- include "ep-data.labels" (dict "root" .root "name" .name) | nindent 4 }}
    {{- with .root.Values.monitoring.labels }}{{ toYaml . | nindent 4 }}{{ end }}
spec:
  selector:
    matchLabels:
      {{- include "ep-data.selector" (dict "name" .name) | nindent 6 }}
  endpoints:
    - port: {{ .port | default "metrics" }}
      interval: 15s
      {{- with .path }}
      path: {{ . }}
      {{- end }}
{{- end }}
{{- end -}}

{{- define "ep-data.podPlacement" -}}
{{- with .Values.global.nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.global.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/* Spread the pods of one group over zones (best effort: a 3-node laptop cluster must still schedule). */}}
{{- define "ep-data.spread" -}}
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: {{ .root.Values.global.zoneKey }}
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        eventpulse.io/group: {{ .group }}
{{- end -}}

{{/* postgres_exporter as a sidecar of one Postgres pod (localhost). */}}
{{- define "ep-data.pgExporter" -}}
- name: exporter
  image: {{ .root.Values.postgres.exporter.image }}
  imagePullPolicy: {{ .root.Values.global.imagePullPolicy }}
  env:
    - { name: DATA_SOURCE_URI, value: "127.0.0.1:5432/{{ .db }}?sslmode=disable" }
    - { name: DATA_SOURCE_USER, valueFrom: { secretKeyRef: { name: {{ .root.Values.secrets.postgres }}, key: POSTGRES_USER } } }
    - { name: DATA_SOURCE_PASS, valueFrom: { secretKeyRef: { name: {{ .root.Values.secrets.postgres }}, key: POSTGRES_PASSWORD } } }
  ports:
    - { name: metrics, containerPort: 9187 }
  securityContext:
    runAsNonRoot: true
    runAsUser: 65534
    allowPrivilegeEscalation: false
    readOnlyRootFilesystem: true
    capabilities: { drop: [ALL] }
  resources:
    {{- toYaml .root.Values.postgres.exporter.resources | nindent 4 }}
{{- end -}}

{{/* redis_exporter as a sidecar of one Redis pod. */}}
{{- define "ep-data.redisExporter" -}}
- name: exporter
  image: {{ .root.Values.redis.exporter.image }}
  imagePullPolicy: {{ .root.Values.global.imagePullPolicy }}
  env:
    - { name: REDIS_ADDR, value: "redis://127.0.0.1:{{ .port }}" }
  ports:
    - { name: metrics, containerPort: 9121 }
  securityContext:
    runAsNonRoot: true
    runAsUser: 65534
    allowPrivilegeEscalation: false
    readOnlyRootFilesystem: true
    capabilities: { drop: [ALL] }
  resources:
    {{- toYaml .root.Values.redis.exporter.resources | nindent 4 }}
{{- end -}}
