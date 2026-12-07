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
# the topic partitions a consumer reads: autoscaling may not exceed them (guardrail). Prefer kafka.topics (helmfile
# passes the environment's topics to every service); consumer.partitions is the fallback when a topic is not listed.
consumer:
  partitions: 0
# Every topic and its partitions (deploy/helm/environments/_shared/apps.yaml.gotmpl, from the environment's kafka
# values: the same numbers ep-data creates the topics with). The ScaledObject guardrail reads them.
kafka:
  topics: {}
# Step 6a (S7-F4): HPA on CPU for the stateless APIs. Target = utilization of the CPU REQUEST (ADR 0029: no CPU limit).
# behavior: up fast (no stabilization; +100% or +4 pods per 15 s, whichever is more), down slow (5 min window, one pod
# per minute): docs/design/autoscaling.md.
autoscaling:
  hpa:
    enabled: false
    minReplicas: 2
    maxReplicas: 4
    targetCPUUtilization: 60
    behavior:
      scaleUp:
        stabilizationWindowSeconds: 0
        selectPolicy: Max
        policies:
          - { type: Percent, value: 100, periodSeconds: 15 }
          - { type: Pods, value: 4, periodSeconds: 15 }
      scaleDown:
        stabilizationWindowSeconds: 300
        selectPolicy: Min
        policies:
          - { type: Pods, value: 1, periodSeconds: 60 }
  # Step 6b (S7-F4): KEDA on the consumer group's Kafka lag. A role (roles.<role>.keda) overrides any key.
  keda:
    enabled: false
    # KEDA's paused annotation (autoscaling.keda.sh/paused-replicas: this value): a lag test / a drain parks the
    # Deployment at this many replicas; null = not paused
    pausedReplicas: null
    minReplicas: 1
    # 0 = the topic's partitions (kafka.topics); a higher value fails the render
    maxReplicas: 0
    pollingInterval: 15
    cooldownPeriod: 300
    # the in-cluster brokers (helmfile sets the environment's data namespace)
    bootstrapServers: eventpulse-kafka-bootstrap.ep-data.svc:9092
    consumerGroup: ""
    topic: ""
    # lag per replica: what one pod clears in about 30 s (measured: docs/design/autoscaling.md)
    lagThreshold: 1000
    # below this total lag the scaler is inactive (only matters for scale to and from zero)
    activationLagThreshold: 0
    offsetResetPolicy: earliest
    # never more replicas than partitions with lag (an idle consumer gets no partition)
    allowIdleConsumers: false
    limitToPartitionsWithLag: true
    # a TriggerAuthentication name (cloud with SASL / TLS); empty = none
    authenticationRef: ""
    behavior:
      scaleUp:
        stabilizationWindowSeconds: 0
        selectPolicy: Max
        policies:
          - { type: Percent, value: 100, periodSeconds: 15 }
          - { type: Pods, value: 4, periodSeconds: 15 }
      scaleDown:
        stabilizationWindowSeconds: 300
        selectPolicy: Min
        policies:
          - { type: Pods, value: 1, periodSeconds: 60 }
# sink-clickhouse style: one Deployment per role; each role may set enabled, replicas, env, secretEnv, resources, args,
# keda (overrides of autoscaling.keda: topic, consumerGroup, lagThreshold, ...)
roles: {}
prometheusRules: []
{{- end -}}
