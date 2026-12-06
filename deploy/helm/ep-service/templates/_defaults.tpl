{{/*
The defaults every service chart starts from. A service chart's values.yaml (and the environment's values) override
them key by key; "ep-service.all" merges them in before rendering. The probe, shutdown and resource policies are
ADR 0029 (CPU limits and requests) and ADR 0030 (probes).
*/}}
{{- define "ep-service.defaults" -}}
nameOverride: ""
image:
  registry: k3d-ep-registry.localhost:5005
  repository: ""
  tag: local
  pullPolicy: IfNotPresent
replicas: 1
port: 8080
args: []
# plain settings (a ConfigMap, envFrom); globalEnv is the environment-wide part (helmfile sets it), env the service's
globalEnv: {}
env: {}
# NAME: { secret: <Secret>, key: <key>[, optional: true] }
secretEnv: {}
# a Secret mounted read-only (for the <NAME>_FILE convention of packages/lifecycle)
secretFiles: []
extraVolumes: []
extraVolumeMounts: []
podLabels: {}
podAnnotations: {}
# 75% of the memory limit is the V8 heap (NODE_OPTIONS=--max-old-space-size): room for buffers, librdkafka, stacks
heapPercent: 75
resources:
  requests: { cpu: 50m, memory: 128Mi }
  # memory limit always; a CPU limit only when a value sets limits.cpu (ADR 0029: throttling hurts p99 more than a
  # noisy neighbour does, and requests already decide the share under contention)
  limits: { memory: 256Mi }
rollingUpdate: { maxSurge: 1, maxUnavailable: 0 }
# > preStop.sleepSeconds + SHUTDOWN_DEADLINE_MS (default 25 s): 8 + 25 = 33 < 40
terminationGracePeriodSeconds: 40
# endpoints removal propagates to kube-proxy / Envoy while the pod still serves (the readiness flip alone is not enough)
preStop: { sleepSeconds: 8 }
probes:
  readiness: { enabled: true, path: /readyz, periodSeconds: 2, failureThreshold: 3, timeoutSeconds: 1 }
  liveness: { enabled: true, path: /healthz, periodSeconds: 10, failureThreshold: 3, timeoutSeconds: 2 }
  startup: { enabled: true, path: /healthz, periodSeconds: 2, failureThreshold: 30, timeoutSeconds: 2 }
service:
  enabled: true
  headless: false
pdb:
  enabled: true
  maxUnavailable: 1
serviceMonitor:
  enabled: true
  interval: 15s
topologySpread:
  # local: a 3-node cluster must still schedule; cloud values: DoNotSchedule
  whenUnsatisfiable: ScheduleAnyway
nodeSelector: {}
nodeAffinity: {}
tolerations: []
priorityClassName: ""
networkPolicy:
  enabled: true
  dataNamespace: ep-data
  observabilityNamespace: ep-observability
  fromEnvoy: false
  # app.kubernetes.io/name of the ep-app pods allowed in / out
  from: []
  to: []
  extraEgress: []
# the topic partitions a consumer reads: autoscaling may not exceed them (guardrail)
consumer:
  partitions: 0
autoscaling:
  hpa:
    enabled: false
    minReplicas: 2
    maxReplicas: 4
    targetCPUUtilization: 70
    behavior: {}
  keda:
    enabled: false
    minReplicas: 1
    maxReplicas: 3
    pollingInterval: 15
    cooldownPeriod: 120
    bootstrapServers: ""
    consumerGroup: ""
    topic: ""
    lagThreshold: 1000
# sink-clickhouse style: one Deployment per role; each role may set enabled, replicas, env, secretEnv, resources, args
roles: {}
prometheusRules: []
{{- end -}}
