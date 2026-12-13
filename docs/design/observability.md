# Observability design (Stage 7, S7-F8)

Step 2a: structured logs, standard metrics and the cardinality guard. Step 2b: traces across Kafka and the outbox,
exemplars. Step 2c: the logs backend, Grafana links and the Stage 7 dashboards.

**What is measured where**

| Signal | Produced by | Collected by | Stored in (local retention) | Read in |
| --- | --- | --- | --- | --- |
| Logs | `packages/logger`, JSON on stdout (`.run/<svc>.log` for `make up`, Docker logs for the compose apps) | Grafana Alloy | Loki (72 h) | Grafana Explore (Loki), "Logs for this span" from a trace |
| Metrics | `packages/metrics` and each service's registry, `/metrics` (OpenMetrics) | Prometheus scrape (15 s) | Prometheus (exemplars kept) | Stage 7 dashboards, alerts |
| Traces | `packages/telemetry` (OpenTelemetry SDK, preloaded) | OpenTelemetry Collector (OTLP gRPC :4317), tail sampling | Tempo (72 h) | Grafana Explore (Tempo), from an exemplar, from a log line |

## Logs

Every service logs through `packages/logger` (pino). Each line is one JSON object on stdout:

```json
{"level":"info","ts":"2026-12-06T10:00:00.000Z","service":"ingest-api","version":"sha-0f90e1a0f1de","pod":"ingest-api-7d9f-x2k","msg":"ingest-api listening on :8000","request_id":"…","tenant_id":"…","trace_id":"…","span_id":"…"}
```

- **Base fields:** `ts`, `level` (as text), `service` (`SERVICE_NAME`, default the service's own name), `version`
  (`SERVICE_VERSION`; the image sets it to its tag), `pod` (`HOSTNAME`), `msg`.
- **Context fields** come from AsyncLocalStorage (`withLogContext`) and the context providers: `request_id`,
  `tenant_id`, and from step 2b `trace_id` and `span_id`.
- **Level:** `LOG_LEVEL`. When it is unset, `LOG_ENABLED=true` means `debug` and anything else means `info`.
  - Why not "`LOG_ENABLED=true` means `info`", as the plan said: `LOG_ENABLED` was the Stage 0-6 verbose switch, and
    what it turned on is per-batch and per-assignment chatter, the `log(line)` callbacks.
  - Those callbacks now log at `debug`, which keeps `info` free of anything per request or per message. Startup,
    shutdown phases, warnings and errors stay at `info`, `warn` and `error`.
- **Hot-path policy:**
  - Nothing is logged per request or per message at `info`; errors are always logged.
  - A slow HTTP request (`LOG_SLOW_MS`, default 1000) is logged at `warn` with probability `LOG_SAMPLE_RATE` (default
    0.01), through the HTTP metrics' `onFinish` hook.
  - Measured (`tests/observability`, `[S7-F8.logs]`): 1 line during 1000 requests at `info`.
- **Redaction:** `authorization` and `x-api-key` headers, and any `*.password`, `*.secret`, `*.token` or `*.api_key`
  field, are written as `[redacted]`.
- **Nest services:** `PinoNestLogger` turns Nest's own lines (startup, the route map, the exception handler) into JSON
  lines with a `nest_context` field.
- **Shared packages** log through `getLogger()`, the service's logger: packages/pg (idle client errors), packages/
  lifecycle (config errors as `config_errors[]`, shutdown phases, the heap line) and packages/ssrf-guard (blocked webhook
  destinations).
- `LOG_PRETTY=1` gives human-readable lines in a local terminal.
- `make lint-console` (oxlint `no-console` over `services/*/src`, CLIs excepted) keeps `console.*` out of service code.

## Standard metrics

| Metric | Labels | Where |
| --- | --- | --- |
| `ep_build_info` = 1 | `service`, `version`, `revision` | every service (`SERVICE_VERSION`, `SERVICE_REVISION`: the image sets both) |
| `http_server_requests_total` | `service`, `route`, `method`, `code` | every HTTP service, the health/debug ports of the consumers included |
| `http_server_request_duration_seconds` | `service`, `route`, `method`; buckets 0.001-5 with 0.05 (the latency SLO is "under 50 ms") | same |
| `http_server_requests_in_flight` | `service` | same |
| `ep_consumer_records_total` | `service`, `topic`, `outcome` (ok \| error) | every Kafka consumer |
| `ep_consumer_batch_duration_seconds` | `service`, `topic` | same |
| `ep_consumer_lag` | `service`, `topic`, `partition` | eachBatch consumers: the client's own view after each batch (the kafka-exporter's view stays for KEDA) |
| `ep_consumer_rebalances_total` | `service`, `group`, `reason` (assign \| revoke) | every consumer: assignment changes, polled every 2 s |
| `ep_consumer_assigned_partitions` | `service`, `group` | same |
| `ep_producer_records_total` | `service`, `topic`, `outcome` | every Kafka producer |
| `ep_producer_ack_duration_seconds` | `service`, `topic` | same |
| default Node metrics | | `collectDefaultMetrics`, as before |

- **Route labels.** `route` is always a template, never the raw path.
  - On a node:http service it is the service's template list (`routeMatcher`). On a Nest service it is Express's
    matched route.
  - A request answered before routing (a 401 from auth, a 429, a 413) gets its template from the app's own route table
    (`expressAppRoute`), not "other".
  - `/healthz`, `/readyz` and `/metrics` are not counted: probe and scrape traffic would distort RED.
- **Kafka metrics without touching the consumers.** Each service calls `instrumentKafkaClients(registry, service)` once
  at startup, before it creates a client. `createKafka()` then returns clients whose `producer.send()` and
  `consumer.run({ eachBatch | eachMessage })` record the metrics above. All 22 client creation sites were covered with
  no change, and a new one is covered by default.
- **`group` label.** Added to the rebalance and assignment metrics, beyond the plan, because one process can run several
  groups (sink-clickhouse's three roles, the notifier's retry tiers, the config consumers). Its values are bounded per
  process.
- **Names kept in parallel, then retired (Stage 7 close-out).** The close-out removed only exact duplicates of the
  standard:
  - ingest-api's `http_requests_total`, `http_request_duration_seconds` and `http_requests_in_flight`, replaced by
    `http_server_*` (label `status` became `code`). Its `/debug/stats` `http` block reads the standard metrics;
  - the rule engine's `ep_rule_engine_is_leader`, replaced by `ep_rule_engine_assigned_partitions`.

  The Stage 1-2 dashboards and the B10 / K12 experiment scripts were moved to the new names in the same commit. Kept:
  - the Stage 0 dashboards and the lab (`labs/stage-0-foundations`) keep the old names, which the lab itself still
    emits;
  - domain metrics that no standard metric replaces: `ep_kafka_messages_acked_total` (the S2-F7 audit's evidence),
    `ep_ch_sink_*`, `ep_processor_*`, `ep_http_503_total{reason}`, `ep_http_request_duration_seconds{tenant}` (Stage 5
    isolation), and the outbox relay's `ep_outbox_relay_is_leader` (a real single leader per database);
  - the experiment write-ups (READMEs, Learnings) quote the names as they were when they ran.
- **Labels added at scrape time.** In Kubernetes the `namespace` and `pod` labels come from the ServiceMonitor, not
  from the app.

## Cardinality

**The guard.** `tools/metrics-lint` (`make metrics-lint`, and `make metrics-lint-cloud`) scrapes every service. It
fails when:

- a metric carries a forbidden label (`tenant`, `tenant_id`, `event_id`, `api_key`, `endpoint`, `url`, `path`) and is
  not on the allow-list (`tools/metrics-lint/allowlist.json`), or has more distinct values than the profile's cap;
- a service exposes more than `seriesBudget` (2 000) series.

Profiles:

- `local` allows the Stage 5-6 caps.
- `cloud` (services with `METRICS_TENANT_LABELS=off`) allows one value (`__all__`), and 20 for the top-N gauges.

**Run time.** Alert `PrometheusHeadSeriesGrowth` (ticket) fires when head series grow more than 50% in an hour above
5 000 series (`deploy/observability/rules/stage-7.yml`, promtool-tested). Dashboard: "EventPulse / Cardinality
(Stage 7)".

**Per-tenant and per-endpoint labels: the decision table.**

| Metric | Label | Local (`METRICS_TENANT_LABELS=on`) | Cloud (`off`) | Why it has the label |
| --- | --- | --- | --- | --- |
| `ep_http_request_duration_seconds` | `tenant` | per tenant, folded past `TENANT_LABEL_MAX` (500) into `__other__` | `__all__` | S5-F3 isolation latency per tenant (isolation suite) |
| `ep_ratelimit_requests_total` | `tenant` | same | `__all__` | S5-F2 decisions per tenant; the hot-tenant detector's Prometheus source |
| `ep_ratelimit_denied_total` | `tenant` | same | `__all__` | S5-F2 |
| `ep_ingest_payload_rejected_total` | `tenant` | same | `__all__` | S5-F1 |
| `ep_ingest_queue_tenant_messages` | `tenant` | same | `__all__` | S5-F3 queue share |
| `ep_notifier_attempts_total`, `ep_notifier_delivery_duration_seconds`, `ep_notifier_inflight`, `ep_notifier_breaker_state` | `endpoint` | per endpoint, folded past `ENDPOINT_LABEL_MAX` (100) | `__all__` | S5-F8 / S5-F9 per endpoint |
| `ep_rule_actions_suppressed_total` | `tenant` | per tenant, folded past 500 | `__all__` | S5-F7 alert-storm suppression |
| `ep_migration_state` | `tenant` | the tenants of this migrator's migrations | `__all__` (the `migration` label identifies them) | S6-F6 |
| `ep_hot_tenant_buckets` | `tenant` | top-N by design (the hot list), cap 20 | unchanged, cap 20 | S6-F7 salting |
| `ep_freshness_seconds`, `ep_freshness_probe_timeouts_total` | `path` | 3 values (`raw`, `mv`, `processor`): a fixed enum, not a URL path | unchanged | S4-F8 freshness per data path |

**Local versus cloud.** Locally `METRICS_TENANT_LABELS` is on (the default): the Stage 5/6 suites and the hot-tenant
detector read those series. The cloud values (step 3b) set it off, and **also `HOT_RATE_SOURCE=redis`**: with the
labels off, the detector's Prometheus query (`sum by (tenant) (rate(ep_ratelimit_requests_total…))`) has no per-tenant
series, so it must read the usage counters in Redis.

**Measured** (`tests/observability`):

- With 50 tenants, ingest-api with labels off has every tenant series as `__all__` and 1 075 series in total; it passes
  the cloud guard.
- With labels on, it has 50 tenant values: it passes the local guard and fails the cloud one, which is why the cloud
  values set it off.
- Running pipeline, series per service: ingest-api 1 196, sink-clickhouse 395, processor 331, partition-maint 308,
  query-api 201, outbox-relay 184, admin-api 167.

## Traces

**Loading.** `packages/telemetry` is preloaded, so the instrumentation patches `http`, `pg`, `ioredis` and `undici`
before the app imports them (ESM needs the loader hook registered first):

- `make up` runs `node --import @eventpulse/telemetry/register dist/main.js`;
- the image's entrypoint imports `register.js` statically, then the app dynamically;
- a test that spawns services sets `NODE_OPTIONS=--import @eventpulse/telemetry/register`.

`OTEL_SDK_DISABLED=true` turns it all off. The service name is `SERVICE_NAME`, else the package name. Resource
attributes: `service.name`, `service.version`, `deployment.environment`, `k8s.pod.name`.

**Instrumented:** incoming and outgoing HTTP (probe and scrape routes ignored; a span is named `METHOD /route/template`
once the route is known), `pg`, `ioredis`, `undici` (the notifier's webhooks). Outgoing spans are made only inside a
trace (`requireParent…`), so background polling makes no root spans. A call to `CLICKHOUSE_URL` is named
`clickhouse.<verb>` with `db.system=clickhouse`.

**Sampling.**

- *Head, in each service:* `parentbased(traceidratio(OTEL_TRACES_SAMPLER_ARG))`, default 0.1. A request with
  `x-ep-trace: 1` is always sampled: the force flag is a context key set by a propagator, and the sampler then writes
  `tracestate ep=force` and the span attribute `ep.force=true`. Every later hop sees `ep=force` in the tracestate it
  receives and keeps it.
- *Tail, in the collector* (`deploy/observability/otel/collector.yaml`): keep a trace with an ERROR span, a trace over
  500 ms, a trace with `ep.force=true`, and 5% of the rest (`decision_wait` 10 s).
- *k8s:* the `k8sattributes` processor is added by the cluster's values (step 3a); compose has no Kubernetes API.

**Kafka** (the confluent client has no auto-instrumentation; `packages/kafka-config/src/instrument.ts`, inside the
same `createKafka()` wrappers as the 2a metrics, so no call site changed):

- *Produce:* each record that carries a sampled `traceparent` gets a `<topic> publish` span (PRODUCER), and its header
  is rewritten to point at that span. ingest-api injects the request's context into each record (120 bytes counted in
  the batch size).
- *Consume:* each sampled record gets a `<topic> process` span (CONSUMER) whose **parent** is the producer span, so one
  event stays one trace. Its header is rewritten to the process span, so code that reads the headers later continues
  from there. With more than one sampled record, a `<topic> batch` span has the last one as parent and **links** to the
  others (at most 10). Unsampled records cost one header parse.
- *Later work on buffered records* (`traceBatch(name, headers[], fn)`): the same rule, parent = the last sampled
  record, links to the rest. sink-clickhouse's `events_raw flush` uses it, so `clickhouse.insert` is a child of the
  flush and the flush links the records it wrote.
- *An aggregate has many parents.* The processor remembers the last sampled context per (tenant, type) as it merges;
  the emitted `aggregates.out` record carries that one context. Choosing one parent keeps "one tagged event is one
  trace"; the other contributors are not linked (the emit runs on a timer, outside their batch). rule-engine does the
  same per tenant: `rule-engine.evaluate` continues the last sampled aggregate it read.
- A forced record writes one info line per hop (`traced record`, with `trace_id`), so its path is in Loki too.

**Outbox.** The trace context rides in the outbox row's existing `headers` jsonb column: `enqueue()` adds the active
context's `traceparent` / `tracestate` when the caller set none, and the relay already copies `headers` to the Kafka
record. No migration (the plan's separate `trace_context` column turned out unnecessary). So alert transition → relay
→ `actions.pending` → notifier → webhook is one trace, and so is admin change → relay → `config.changed`.

**Exemplars.** Every registry is OpenMetrics (`newRegistry()`), the only format that carries exemplars, and Prometheus
runs with `--enable-feature=exemplar-storage`. `http_server_request_duration_seconds` observations made inside a sampled
span carry `trace_id`. All counters already ended in `_total`, so no metric name changed.

**Shutdown.** packages/lifecycle runs a `flush_traces` phase (2 s budget) before exit.

**Measured** (`make observability-int`):

- one `x-ep-trace: 1` event → one trace through ingest, `events.raw`, both sinks, ClickHouse, the processor and
  `aggregates.out`; 10 log lines in Loki and an exemplar in Prometheus with its `trace_id`
  (`docs/generated/trace-e2e.json`);
- a rule firing on traced aggregates → rule-engine, outbox-relay, notifier and the webhook POST in that trace, the
  notifier's process span a child of the relay's publish span;
- overhead (`docs/generated/trace-overhead.json`, ingest-api at 300 requests/s, median of 3 interleaved rounds): p99
  off 69.7 ms, 1% 70.7 ms (+1.4%), 100% 70.9 ms (+1.7%); p50 6.9 / 7.1 / 7.2 ms. A laptop running the whole stack makes
  p99 noisy (one off round hit 159 ms; an earlier run during image builds gave 110 / 108 / 116 ms), so the bar is 5%
  of the median plus 1 ms.

## Logs backend

- **Alloy** (`deploy/observability/alloy/config.alloy`) tails `.run/*.log` (services started by `make up`) and the
  Docker logs of the `eventpulse-apps` compose project. In k8s the same pipeline reads pod logs (step 3a).
- **Labels:** only `service`, `level` and `source` (k8s adds `namespace`). `trace_id`, `tenant_id`, `request_id` stay
  in the line and are queried with `| json`, so per-tenant or per-trace values never become streams.
- **Loki** single binary, filesystem, tsdb v13, 72 h retention.
- **Links in Grafana:** a Loki line's `trace_id` opens the trace in Tempo (derived field); a span opens its logs
  (Tempo → Loki, by `service` and `trace_id`) and its service's metrics; a Prometheus exemplar opens its trace.

## Dashboards

Generated by `deploy/observability/dashboards/stage-7/generate.py` (`make dashboards`), provisioned into the Grafana
folder "Stage 7" (compose: file provider; k8s: ConfigMaps for the sidecar, step 3a).

| Dashboard | Contents |
| --- | --- |
| Pipeline overview | ingest rate, 5xx ratio, p50-p99, produce rate, lag per group, sink and processor throughput, freshness, deliveries, deploy annotations (`ep_build_info` changes) |
| Service RED (`$service`) | rate by route, error ratio by code, latency heatmap with exemplars, in-flight, versions |
| Consumers (`$group`) | lag per partition, records/s, batch duration, rebalances, assigned partitions |
| Resources USE | k8s only (CPU vs request/limit, throttling, memory vs limit, OOM, restarts, PVCs) |
| Data plane | Kafka, Postgres / PgBouncer, Redis, ClickHouse |
| Envoy, Autoscaling, SLO | skeletons, filled in steps 5, 6 and 4a |

A panel whose data cannot exist yet carries `"ep": {"expect": "<reason>"}` (k8s, step-4a, step-5, step-6b, step-7b,
notifier). The no-data test (`tests/observability/test/dashboards.int-spec.ts`) runs every other panel's queries
through Grafana's `/api/ds/query` after load and fails on an empty one.

## Naming and cardinality rules (summary)

- Metric names: `ep_*` for EventPulse metrics, `http_server_*` for RED; base units (`_seconds`, `_bytes`); counters end
  in `_total`; labels are bounded enums or templates, never ids.
- Span names: `METHOD /route/template`, `<topic> publish | process | batch`, `<table> flush`, `clickhouse.<verb>`,
  `rule-engine.evaluate`. Ids go in attributes (`ep.event_id`, `ep.tenant_id`, `ep.event_type`), which TraceQL can
  search.
- Log labels: `service`, `level`, `source`, `namespace` only.

## SLOs and alerting (steps 4a, 4b)

The SLOs, their SLIs and the error budget policy: [docs/slo.md](../slo.md). Every alert and why it pages or not:
[docs/alerts.md](../alerts.md).

- **One rule source**: `deploy/observability/rules/*.yml` (stage-6, stage-7, `slo.generated.yml`), loaded by compose's
  Prometheus (a read-only mount) and, as PrometheusRules, by the cluster's (the `ep-observability` chart wraps every
  file). Rules select on `service` and metric names, never on `job` (the job names differ between the two).
- **Generated**: `deploy/observability/slo.yaml` -> `tools/slo-gen` -> recording rules `slo:sli_total:rate<w>`,
  `slo:sli_error:ratio_rate<w>` (5m ... 3d, 30d), `slo:error_budget_remaining:ratio`, `slo:objective:ratio`, and the
  multi-window burn-rate alerts. `make slo-check` (CI) compares with the committed files and checks the runbooks.
- **Tests**: `make prom-rules-test` (promtool, `deploy/observability/tests/`: every SLO fires and resolves, the slow
  burn, the ticket, the low-traffic guard, canary loss, data-plane pages), `make alertmanager-test` (amtool: routes),
  `make alerting-int` (live, compose: a burn-rate page end to end with the test profile, inhibition, the deadman).
- **New SLI metrics**: `ep_notifier_first_attempt_delay_seconds` (notifier), the canary's `ep_canary_*` and the
  deadman's `ep_deadman_*` (tools/canary). Freshness uses the existing prober histogram plus its timeout counter.
- **Routing**: Alertmanager (`deploy/observability/alertmanager/config.yml`, the same file in compose and Kubernetes):
  page -> pager, ticket -> tickets, info -> nowhere, Watchdog -> deadman every minute; data-plane pages inhibit the SLO
  pages they cause.
