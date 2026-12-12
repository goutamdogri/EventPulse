{{/* tag@digest when image.digests has the image (S7 step 7b) */}}
{{- define "ep-jobs.image" -}}
{{- $d := index (.root.Values.image.digests | default dict) .name -}}
{{- if .root.Values.image.registry }}{{ .root.Values.image.registry }}/{{ end }}eventpulse/{{ .name }}:{{ .root.Values.image.tag }}{{ with $d }}@{{ . }}{{ end }}
{{- end -}}

{{/* A hook Job: dict root, name, image, weight, args, command, env (list of EnvVar), volumes, mounts */}}
{{- define "ep-jobs.job" -}}
apiVersion: batch/v1
kind: Job
metadata:
  name: {{ .name }}
  labels:
    app.kubernetes.io/part-of: eventpulse
    app.kubernetes.io/name: {{ .name }}
    app.kubernetes.io/component: setup-job
    eventpulse.io/job: "true"
  annotations:
    helm.sh/hook: pre-install,pre-upgrade
    helm.sh/hook-weight: {{ .weight | quote }}
    # a failed Job stays for `kubectl logs`; the next release replaces it
    helm.sh/hook-delete-policy: before-hook-creation,hook-succeeded
spec:
  backoffLimit: {{ .root.Values.backoffLimit }}
  activeDeadlineSeconds: {{ .root.Values.activeDeadlineSeconds }}
  ttlSecondsAfterFinished: 3600
  template:
    metadata:
      labels:
        app.kubernetes.io/part-of: eventpulse
        app.kubernetes.io/name: {{ .name }}
        eventpulse.io/job: "true"
    spec:
      restartPolicy: Never
      enableServiceLinks: false
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        seccompProfile: { type: RuntimeDefault }
      containers:
        - name: job
          image: {{ include "ep-jobs.image" (dict "root" .root "name" .image) }}
          imagePullPolicy: {{ .root.Values.image.pullPolicy }}
          {{- with .command }}
          command: {{ toJson . }}
          {{- end }}
          {{- with .args }}
          args: {{ toJson . }}
          {{- end }}
          env:
            - { name: SERVICE_NAME, value: {{ .name | quote }} }
            - { name: SERVICE_VERSION, value: {{ .root.Values.image.tag | quote }} }
            {{- with .env }}{{ toYaml . | nindent 12 }}{{ end }}
          resources:
            {{- toYaml .root.Values.resources | nindent 12 }}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: { drop: [ALL] }
          volumeMounts:
            - { name: tmp, mountPath: /tmp }
            {{- with .mounts }}{{ toYaml . | nindent 12 }}{{ end }}
      volumes:
        - name: tmp
          emptyDir: { sizeLimit: 64Mi }
        {{- with .volumes }}{{ toYaml . | nindent 8 }}{{ end }}
{{- end -}}

{{- define "ep-jobs.secretEnv" -}}
name: {{ .name }}
valueFrom: { secretKeyRef: { name: {{ .secret }}, key: {{ .key | default .name }} } }
{{- end -}}
