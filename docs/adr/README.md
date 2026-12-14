# Architecture decision records

One file per decision: context, options, decision, consequences. Stage 5 (rate limits, config cache, rule engine,
notifier, webhook security) added 0014 to 0020; Stage 6 (the data layer) 0021 to 0027. The same index, with the
design docs around it, is in [docs/README.md](../README.md).

| ADR | Decision |
| --- | --- |
| [0001](0001-kafka-client-library.md) | Kafka client library for the Node services |
| [0002](0002-offsets-in-db-vs-key-dedup.md) | Sink idempotency by key `(tenant_id, event_id)`; offsets stay in Kafka (the Postgres sink and its `sink_offsets` were retired in S4-F9; the key rule lives on in ADR 0010) |
| [0003](0003-dedup-placement.md) | Two dedup layers; correctness only in the sink |
| [0004](0004-redis-vs-postgres-idempotency.md) | Redis for the API idempotency store |
| [0005](0005-avro-vs-protobuf.md) | Avro with a Schema Registry for `events.raw` |
| [0006](0006-retry-topics-vs-in-process.md) | Retry tiers on Kafka topics, DLQ with an index (retry tiers retired with consumer-sink in S4-F9; the DLQ and its index remain) |
| [0007](0007-polling-outbox-vs-cdc.md) | Transactional outbox with a polling, single-leader relay |
| [0008](0008-event-time-and-order-insensitivity.md) | Event time rules, skew bounds at the API, order-insensitive sink |
| [0009](0009-clickhouse-raw-schema.md) | ClickHouse `events_raw`: ordering key, day partitions, column types (hypotheses for W1/W7/W10) |
| [0010](0010-clickhouse-dedup.md) | ClickHouse dedup: ReplacingMergeTree + insert dedup token for raw; the processor protects aggregates |
| [0011](0011-watermark-and-lateness-defaults.md) | Watermark defaults: 10 s out-of-orderness, 2 min lateness, 30 s idle timeout (only when caught up) |
| [0012](0012-checkpoint-store-postgres.md) | Processor checkpoints in Postgres: state blob + offset in one fenced transaction; also the watermark exchange |
| [0013](0013-path-a-vs-path-b.md) | Path B (the processor) is authoritative for the dashboard; Path A stays a comparison path |
| [0014](0014-limiter-algorithm-and-placement.md) | Token bucket for per-tenant ingest limits: one atomic Lua script with Redis `TIME`, integer math, in-memory twins; checked before the body is parsed, cost 1 |
| [0015](0015-redis-vs-in-process-limiter.md) | Direct Redis check by default; the token lease above ~2 000 req/s per tenant; never local-only |
| [0016](0016-limiter-failure-policy.md) | Limiter failure policy: 5 ms budget + breaker in front of Redis; ingest falls back to a local 1/N bucket, outbound actions fail open, `closed` = 503 |
| [0017](0017-cache-invalidation.md) | Config cache: event-driven delete on `config.changed` with a version guard, TTL (5 min ± 20 %) as the safety net |
| [0018](0018-rule-evaluation-and-idempotency.md) | Rules evaluate closed windows in event time with a pure per-rule state machine; actions keyed by (rule_id, alert_id, transition) |
| [0019](0019-notifier-retries-breakers-bulkheads.md) | Notifier failures through retry topics and a DLQ; per-endpoint breakers (deferral without attempts); caps that defer, never block |
| [0020](0020-webhook-security.md) | Webhook SSRF checks at registration, connect (pinned lookup) and every redirect; HMAC-signed payloads, rotating secrets |
| [0021](0021-pgbouncer-transaction-mode.md) | PgBouncer in transaction mode for all request traffic; a `<db>_session` pool only for leader locks and LISTEN; no startup parameters, `SET LOCAL` only |
| [0022](0022-partitioning-keys-and-dedup.md) | Time partitioning of the growing tables; where a unique key dedups, the partition key is a deterministic time from the record (window_start, the source record timestamp), never now() |
| [0023](0023-redis-client-side-sharding.md) | Limiter buckets and cache L2 on two client-side hash rings (no Redis Cluster); reshard strategies immediate / dual-read (default) / drain; invalidation on every owner of the window; breaker per node |
| [0024](0024-shard-directory-and-placement.md) | Shard directory of explicit placements; the ring places only new tenants; overrides are desired placements that never redirect traffic; epoch + audit + outbox per change; directory down = control plane down only |
| [0025](0025-tenant-migration-and-fencing.md) | Tenant moves by change capture in the source (trigger + changelog queue), SQL checksum verification, a short write freeze at cutover, storage-level fences (EP001 moved / EP002 frozen) that make stale routers fail loudly and correct themselves; safety period before the old copy is deleted |
| [0026](0026-kafka-hot-partition-mitigation.md) | Hot tenants salted at the producer (`tenant:bucket`, murmur3(event_id) mod K) from a directory hot list (auto + manual); windows merged from per-partition partials; the processor stamps its published watermark so no partial arrives after its window closes |
| [0027](0027-what-we-did-not-shard-and-why.md) | What Stage 6 did not shard (ClickHouse, Kafka beyond partitions, processor state, the directory) and when each sharded mechanism would be worth it in production |
| [0028](0028-stateful-systems-on-kubernetes.md) | Kafka on the Strimzi operator; Postgres, Redis, ClickHouse as StatefulSets with the Stage 6 configs and failover procedure unchanged (names as in compose); external mode per system; no PDB on single-pod systems |
| [0029](0029-cpu-requests-and-limits.md) | CPU requests always, CPU limits off by default (throttling costs p99); memory request and limit always; V8 heap at 75% of the limit; LimitRange and ResourceQuota per namespace |
| [0030](0030-probe-policy.md) | Liveness only `/healthz` (never a dependency), readiness `/readyz` from background checks, startup 60 s; preStop sleep 8 s; grace > preStop + shutdown deadline, enforced at render time |
| [0031](0031-envoy-over-nginx.md) | Envoy at the edge: active health checks on /readyz, outlier detection (no un-eject by health checks), retries only on connect failure with an Idempotency-Key, upstream idle timeout below Node's keep-alive, no panic mode; one config template for compose and k8s |
| [0032](0032-partition-parallel-rule-engine.md) | `aggregates.out` partitioned by `murmur2(tenant) mod P`; the rule engine is a normal group member owning whole partitions, fenced by a per-partition generation (no global leader) |
| [0033](0033-cloud-and-cluster-choice.md) | AWS; k3s on EC2 (one on-demand server, spot agents for the stateless services, on-demand agents for the data plane), public subnets without a NAT gateway, Envoy on a NodePort behind the security group, EBS gp3 with every volume tagged, secrets in SSM |
| [0034](0034-realtime-auth-tickets.md) | Realtime streams authenticate with a 30 s HMAC-signed ticket from query-api, single use through `SET NX` in the main Redis (closed policy when Redis is down), tenant from the ticket only; revocation pushed through `config.changed` (close 4010), sessions capped at 1 h |
| [0035](0035-throttle-rate-and-conflation.md) | Realtime updates throttled to 4 frames/s per subscription by default (`max_hz` down to 0.2, never above the server's), latest value per cell key between frames, subscriptions sharing a group per (tenant, spec, metric, types, rate), one timing wheel with a random phase per group |
| [0036](0036-gateway-fan-out.md) | Every realtime gateway instance reads all of `aggregates.out` and `alerts.changed` itself (no shared bus, no tenant sharding); broker egress and per-instance state grow with the instance count, measured; revisit at the thresholds in the ADR |
| [0037](0037-sse-vs-websocket.md) | WebSocket is the dashboard's transport; SSE is kept equivalent (same frames, seq, resume by `Last-Event-ID`, status) for read-only embeds and networks that break the Upgrade |
| [0038](0038-dashboard-chart-library.md) | uPlot (canvas) draws the dashboard's live charts: 0.3 ms per store update against Recharts' 9.3 ms under the mock flood; Recharts is kept behind `?chart=svg` for experiment U8 |

Stage 9 (realtime, [plan](../plans/stage-9-server-build-plan.md)): 0034-0037; dashboard ([plan](../plans/stage-9-dashboard-plan.md)): 0038.
