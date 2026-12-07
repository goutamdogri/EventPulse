{{/* One Deployment (and its env ConfigMap) per workload. */}}
{{- define "ep-service.deployment" -}}
{{- $root := .root -}}
{{- $v := $root.Values -}}
{{- $w := .w -}}
{{- $roleValues := dict -}}
{{- if $w.role }}{{ $roleValues = index $v.roles $w.role }}{{ end -}}
{{- $env := merge (deepCopy ($roleValues.env | default dict)) (deepCopy ($v.env | default dict)) (deepCopy ($v.globalEnv | default dict)) -}}
{{- $resources := $roleValues.resources | default $v.resources -}}
{{- $replicas := $roleValues.replicas | default $v.replicas -}}
{{- $heapMiB := div (mul (include "ep-service.mib" $resources.limits.memory | int) (int $v.heapPercent)) 100 -}}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ $w.name }}-env
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
data:
  {{- range $k, $val := $env }}
  {{ $k }}: {{ if and (kindIs "float64" $val) (eq $val (floor $val)) }}{{ $val | int64 | quote }}{{ else }}{{ $val | toString | quote }}{{ end }}
  {{- end }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $w.name }}
  labels:
    {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root) "role" $w.role) | nindent 4 }}
spec:
  {{- if not (include "ep-service.autoscaled" (dict "root" $root "w" $w)) }}
  replicas: {{ $replicas }}
  {{- end }}
  revisionHistoryLimit: 5
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: {{ $v.rollingUpdate.maxSurge }}
      maxUnavailable: {{ $v.rollingUpdate.maxUnavailable }}
  selector:
    matchLabels:
      {{- include "ep-service.selector" (dict "name" (include "ep-service.name" $root) "role" $w.role) | nindent 6 }}
  template:
    metadata:
      labels:
        {{- include "ep-service.labels" (dict "root" $root "name" (include "ep-service.name" $root) "role" $w.role) | nindent 8 }}
        {{- with $v.podLabels }}{{ toYaml . | nindent 8 }}{{ end }}
      annotations:
        checksum/env: {{ toJson $env | sha256sum }}
        {{- with $v.podAnnotations }}{{ toYaml . | nindent 8 }}{{ end }}
    spec:
      enableServiceLinks: false
      automountServiceAccountToken: false
      terminationGracePeriodSeconds: {{ $v.terminationGracePeriodSeconds }}
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
        seccompProfile: { type: RuntimeDefault }
      {{- with $v.priorityClassName }}
      priorityClassName: {{ . }}
      {{- end }}
      {{- with $v.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $v.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: topology.kubernetes.io/zone
          whenUnsatisfiable: {{ $v.topologySpread.whenUnsatisfiable }}
          labelSelector:
            matchLabels:
              {{- include "ep-service.selector" (dict "name" (include "ep-service.name" $root) "role" $w.role) | nindent 14 }}
        - maxSkew: 1
          topologyKey: kubernetes.io/hostname
          whenUnsatisfiable: {{ $v.topologySpread.whenUnsatisfiable }}
          labelSelector:
            matchLabels:
              {{- include "ep-service.selector" (dict "name" (include "ep-service.name" $root) "role" $w.role) | nindent 14 }}
      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 100
              podAffinityTerm:
                topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    {{- include "ep-service.selector" (dict "name" (include "ep-service.name" $root) "role" $w.role) | nindent 20 }}
        {{- with $v.nodeAffinity }}
        nodeAffinity:
          {{- toYaml . | nindent 10 }}
        {{- end }}
      containers:
        - name: {{ include "ep-service.name" $root }}
          image: {{ include "ep-service.image" $root }}
          imagePullPolicy: {{ $v.image.pullPolicy }}
          {{- with ($roleValues.args | default $v.args) }}
          args:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          envFrom:
            - configMapRef:
                name: {{ $w.name }}-env
          env:
            - { name: SERVICE_NAME, value: {{ include "ep-service.name" $root | quote }} }
            - { name: SERVICE_VERSION, value: {{ $v.image.tag | quote }} }
            - { name: HOSTNAME, valueFrom: { fieldRef: { fieldPath: metadata.name } } }
            - { name: NODE_OPTIONS, value: "--max-old-space-size={{ $heapMiB }}" }
            {{- range $k, $s := (merge (deepCopy ($roleValues.secretEnv | default dict)) (deepCopy ($v.secretEnv | default dict))) }}
            - name: {{ $k }}
              valueFrom:
                secretKeyRef:
                  name: {{ $s.secret }}
                  key: {{ $s.key }}
                  {{- if $s.optional }}
                  optional: true
                  {{- end }}
            {{- end }}
          ports:
            - { name: http, containerPort: {{ $v.port }}, protocol: TCP }
          {{- with $v.probes }}
          {{- if .startup.enabled }}
          startupProbe:
            httpGet: { path: {{ .startup.path }}, port: http }
            periodSeconds: {{ .startup.periodSeconds }}
            failureThreshold: {{ .startup.failureThreshold }}
            timeoutSeconds: {{ .startup.timeoutSeconds }}
          {{- end }}
          {{- if .readiness.enabled }}
          readinessProbe:
            httpGet: { path: {{ .readiness.path }}, port: http }
            periodSeconds: {{ .readiness.periodSeconds }}
            failureThreshold: {{ .readiness.failureThreshold }}
            timeoutSeconds: {{ .readiness.timeoutSeconds }}
          {{- end }}
          {{- if .liveness.enabled }}
          livenessProbe:
            httpGet: { path: {{ .liveness.path }}, port: http }
            periodSeconds: {{ .liveness.periodSeconds }}
            failureThreshold: {{ .liveness.failureThreshold }}
            timeoutSeconds: {{ .liveness.timeoutSeconds }}
          {{- end }}
          {{- end }}
          lifecycle:
            preStop:
              sleep:
                seconds: {{ $v.preStop.sleepSeconds }}
          resources:
            requests:
              {{- toYaml $resources.requests | nindent 14 }}
            limits:
              memory: {{ $resources.limits.memory }}
              {{- if $resources.limits.cpu }}
              cpu: {{ $resources.limits.cpu }}
              {{- end }}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: { drop: [ALL] }
          volumeMounts:
            - { name: tmp, mountPath: /tmp }
            {{- range $v.secretFiles }}
            - { name: {{ .name }}, mountPath: {{ .mountPath }}, readOnly: true }
            {{- end }}
            {{- with $v.extraVolumeMounts }}{{ toYaml . | nindent 12 }}{{ end }}
      volumes:
        - name: tmp
          emptyDir: { sizeLimit: 64Mi }
        {{- range $v.secretFiles }}
        - name: {{ .name }}
          secret: { secretName: {{ .secret }}, defaultMode: 0400 }
        {{- end }}
        {{- with $v.extraVolumes }}{{ toYaml . | nindent 8 }}{{ end }}
{{- end -}}
