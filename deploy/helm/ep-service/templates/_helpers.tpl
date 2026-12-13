{{/*
ep-service: the library chart every EventPulse service chart uses (Stage 7 step 3b, S7-F2). A service chart is
values plus one template line: {{ include "ep-service.all" . }}. Everything below is driven by values (see the
values.yaml of any service chart, and values.schema.json).
*/}}

{{- define "ep-service.name" -}}
{{- .Values.nameOverride | default .Chart.Name | trunc 50 | trimSuffix "-" -}}
{{- end -}}

{{- define "ep-service.labels" -}}
app.kubernetes.io/part-of: eventpulse
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ .root.Chart.Name }}-{{ .root.Chart.Version | replace "+" "_" }}
app.kubernetes.io/name: {{ .name }}
app.kubernetes.io/version: {{ .root.Values.image.tag | quote }}
{{- with .role }}
app.kubernetes.io/component: {{ . }}
{{- end }}
{{- end -}}

{{- define "ep-service.selector" -}}
app.kubernetes.io/part-of: eventpulse
app.kubernetes.io/name: {{ .name }}
{{- with .role }}
app.kubernetes.io/component: {{ . }}
{{- end }}
{{- end -}}

{{/* registry/repository:tag, or registry/repository:tag@sha256:... when image.digests has the image (S7 step 7b:
deploys pin the digest CI built; the tag stays for humans, the digest is what the node pulls) */}}
{{- define "ep-service.image" -}}
{{- $i := .Values.image -}}
{{- $d := index ($i.digests | default dict) (base $i.repository) -}}
{{- if $i.registry }}{{ $i.registry }}/{{ end }}{{ $i.repository }}:{{ $i.tag }}{{ with $d }}@{{ . }}{{ end }}
{{- end -}}

{{/* A Kubernetes memory quantity in MiB (Ki, Mi, Gi, M, G, or plain bytes). */}}
{{- define "ep-service.mib" -}}
{{- $q := toString . -}}
{{- if hasSuffix "Gi" $q }}{{ mul (trimSuffix "Gi" $q | float64) 1024 | int }}
{{- else if hasSuffix "Mi" $q }}{{ trimSuffix "Mi" $q | float64 | int }}
{{- else if hasSuffix "Ki" $q }}{{ div (trimSuffix "Ki" $q | float64 | int) 1024 }}
{{- else if hasSuffix "G" $q }}{{ div (mul (trimSuffix "G" $q | float64) 1000000000 | int64) 1048576 }}
{{- else if hasSuffix "M" $q }}{{ div (mul (trimSuffix "M" $q | float64) 1000000 | int64) 1048576 }}
{{- else }}{{ div ($q | int64) 1048576 }}
{{- end -}}
{{- end -}}

{{/*
Render-time guardrails: a values mistake fails `helm template` / `helm lint`, not a rollout.
*/}}
{{- define "ep-service.validate" -}}
{{- $v := .Values -}}
{{- $name := include "ep-service.name" . -}}
{{- if not (and $v.resources $v.resources.limits $v.resources.limits.memory) -}}
{{- fail (printf "%s: resources.limits.memory is required (the heap size and the OOM boundary come from it)" $name) -}}
{{- end -}}
{{- if and $v.probes.liveness.enabled (ne $v.probes.liveness.path "/healthz") -}}
{{- fail (printf "%s: the liveness probe must be /healthz, got %s (a liveness check on dependencies restarts every pod when one dependency is down: ADR 0030)" $name $v.probes.liveness.path) -}}
{{- end -}}
{{- $deadlineMs := $v.env.SHUTDOWN_DEADLINE_MS | default 25000 | int -}}
{{- $needS := add $v.preStop.sleepSeconds (div (add $deadlineMs 999) 1000) -}}
{{- if le (int $v.terminationGracePeriodSeconds) (int $needS) -}}
{{- fail (printf "%s: terminationGracePeriodSeconds (%d) must exceed preStop.sleepSeconds (%d) + SHUTDOWN_DEADLINE_MS (%d ms): Kubernetes would SIGKILL a pod still draining" $name (int $v.terminationGracePeriodSeconds) (int $v.preStop.sleepSeconds) $deadlineMs) -}}
{{- end -}}
{{- /* a consumer under an HPA: bounded by its partitions too (KEDA's bound is checked per ScaledObject) */ -}}
{{- if and $v.consumer.partitions $v.autoscaling.hpa.enabled -}}
{{- if gt (int $v.autoscaling.hpa.maxReplicas) (int $v.consumer.partitions) -}}
{{- fail (printf "%s: maxReplicas (%d) exceeds the partitions it consumes (%d): the extra replicas would sit idle" $name (int $v.autoscaling.hpa.maxReplicas) (int $v.consumer.partitions)) -}}
{{- end -}}
{{- end -}}
{{- if and $v.autoscaling.hpa.enabled $v.autoscaling.keda.enabled -}}
{{- fail (printf "%s: autoscaling.hpa and autoscaling.keda are both enabled: KEDA owns the HPA of a scaled consumer" $name) -}}
{{- end -}}
{{- if and $v.pdb.enabled (eq (toString $v.pdb.maxUnavailable) "0") -}}
{{- fail (printf "%s: pdb.maxUnavailable 0 blocks every node drain; use 1 (ADR 0029 / the drain runbook)" $name) -}}
{{- end -}}
{{- end -}}

{{/* The workloads: one Deployment, or one per role (sink-clickhouse raw / agg / late, step 6b). */}}
{{- define "ep-service.workloads" -}}
{{- $name := include "ep-service.name" . -}}
{{- if .Values.roles -}}
{{- range $role, $r := .Values.roles }}
{{- if (dig "enabled" true $r) }}
- name: {{ printf "%s-%s" $name $role }}
  role: {{ $role }}
{{- end }}
{{- end }}
{{- else }}
- name: {{ $name }}
  role: ""
{{- end -}}
{{- end -}}

{{/*
Deep merge of the defaults ("base") and the chart's values ("over"): a key present in "over" wins, even when it is
false, 0 or "" (Sprig's merge / mergeOverwrite skip such values, so `pdb.enabled: false` would be lost); maps merge
key by key, lists replace.
*/}}
{{- define "ep-service.merge" -}}
{{- $out := dict -}}
{{- range $k, $b := .base }}
{{- if hasKey $.over $k }}
{{- $o := index $.over $k }}
{{- if and (kindIs "map" $b) (kindIs "map" $o) }}
{{- $_ := set $out $k (include "ep-service.merge" (dict "base" $b "over" $o) | fromYaml) }}
{{- else }}
{{- $_ := set $out $k $o }}
{{- end }}
{{- else }}
{{- $_ := set $out $k $b }}
{{- end }}
{{- end }}
{{- range $k, $o := .over }}
{{- if not (hasKey $.base $k) }}{{ $_ := set $out $k $o }}{{ end }}
{{- end }}
{{- toYaml $out }}
{{- end -}}
