# Observability design (Stage 7, S7-F8)

Step 2a: structured logs, standard metrics and the cardinality guard. Traces (2b), dashboards and log search (2c)
extend this document.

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
- **Names kept in parallel.** The Stage 0-6 metric names (`http_requests_total`, `ep_kafka_messages_acked_total`,
  `ep_ch_sink_*`, `ep_processor_*`...) are kept alongside until the Stage 7 close-out step decides what to retire.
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
5 000 series (`infra/compose/prometheus/rules/stage-7.yml`, promtool-tested). Dashboard: "EventPulse / Cardinality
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
