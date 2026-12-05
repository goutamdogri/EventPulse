# Hot tenants: salting events.raw keys (Stage 6, step 7a, S6-F7)

With `KAFKA_KEY_MODE=tenant` (the default) every event of a tenant has the same Kafka key, so the same partition. One
tenant sending more than a partition can carry makes that partition (and the processor task that owns it) the
bottleneck for everyone on it. Salting spreads such a tenant over K keys.

## The key

| Tenant | Key | Headers |
| --- | --- | --- |
| not in the hot list | `tenant` | none |
| in the hot list with K | `tenant:bucket`, `bucket = murmur3(lowercase(event_id)) mod K` | `ep-salt: K`, `ep-bucket: bucket` |
| K = 1 | `tenant` (same as unsalted) | `ep-salt: 1`, `ep-bucket: 0` |

- murmur3 is `packages/hashring`'s (the ring's hash); `saltBucket` / `saltedKey` in `packages/kafka-config`.
- `KAFKA_KEY_MODE=event` already spreads every tenant by event id: salting does not apply.
- **The tenant is never parsed from the key.** Every consumer reads the envelope's `tenant_id` (audited in step 7a:
  processor, sink-clickhouse, DLQ, dlq-replay, audit; each has a unit test with a salted key). A dead letter keeps the
  salted key and headers byte for byte, so a replay lands on the original's partition.

## Retries and dedup

The same `event_id` always gets the same bucket while K does not change, so a client retry or an idempotency replay
lands on the same partition and the processor's per-partition dedup still catches it. A change of K is a new epoch: a
duplicate that straddles it can land on another partition. It is then caught by the ingest idempotency key (Stage 3)
and by ClickHouse's dedup (Stage 4). This is a guarantee change, written into `docs/delivery-guarantees.md` at the
Stage 6 close-out.

## Ordering

Order is kept per bucket, not across a salted tenant's buckets. Nothing in EventPulse depends on cross-event order
(Stage 4, ADR 0008: order-insensitive aggregates). `tests/stream/test/ordering-salted.e2e-spec.ts` documents the loss.

## Merging the partials (step 7b)

The processor emits one partial per (tenant, type, window, start, source partition); Path B and the rule engine sum
the latest version of each. The processor stamps records with its published watermark, so the rule engine never closes
a window before every partial of it arrived ([processor design](design/processor.md#salted-tenants-stage-6-step-7b)).
`tests/stream/test/golden-salted.e2e-spec.ts` checks K = 1, 4, 8, 16 against the SQL reference and the unsalted run's
rule transitions; metrics `ep_agg_partials_per_window{tenant_class}`, `ep_agg_merge_lag_seconds{tenant_class}`.

## The hot list

`hot_tenants` in pg-directory (`db/directory-migrations/0005_hot_tenants.sql`): `tenant_id, buckets (1|2|4|8|16|32),
source (auto|manual), since, epoch, reason`. Every change is a directory change: `shard_map_epoch` + 1, a
`directory_audit` row, `config.changed kind=hot_list` from the directory's outbox.

| Who | How | Rule |
| --- | --- | --- |
| operator | `PUT /v1/admin/tenants/:id/salting { buckets, reason? }` | always written, source `manual`; an auto entry becomes manual |
| operator | `DELETE /v1/admin/tenants/:id/salting` | removes any entry (the detector may salt it again later) |
| detector | tenant-migrator, see below | writes only `auto`; never changes or removes a manual entry |

`GET /v1/admin/hot-tenants`, `GET /v1/admin/tenants/:id/salting` read it.

### Ingest nodes

ingest-api holds the list (`HotList`, `packages/shard-router`): loaded whole at start, reloaded on
`config.changed kind=hot_list` with a newer epoch (when its invalidation consumer runs) and when the directory epoch
moved at the `HOT_LIST_POLL_MS` poll (default 5 s). Directory down: the cached list is kept (salting spreads load, it
does not decide correctness); a node that never loaded the list salts nothing. `GET /debug/hot-list` shows what a node
salts with; `ep_hot_list_epoch{service}`, `ep_hot_list_tenants`, `ep_ingest_salted_events_total{buckets}`.
Knobs: `SALTING` (default true), `HOT_LIST_POLL_MS`.

Measured (`docs/generated/salting.json`, two nodes, 200 ms poll): change -> both nodes salting in ~60 ms (salt) and
~160 ms (unsalt).

## Automatic detection

A loop in `services/tenant-migrator` (`src/hot-detector.ts`), on the instance holding the directory lease
`hot-detector` (`leader_lease`; PgBouncer transaction mode allows no session advisory lock). Every
`HOT_DETECT_INTERVAL_MS` (10 s) it reads every tenant's ingest rate and decides:

- **threshold** = the lower of `HOT_TENANT_SHARE x HOT_PARTITION_CAPACITY_EPS` (0.25 x 2000) and
  `HOT_TENANT_EVENTS_PER_S` (off by default);
- **salt** with `HOT_DEFAULT_BUCKETS` (8) after `HOT_DETECT_FOR` (3) consecutive intervals above it;
- **unsalt** an auto entry after `HOT_UNSALT_FOR` (12) consecutive intervals below **half** of it (hysteresis);
- a failed rate reading skips the interval; streaks live in the leader's memory (a new leader starts from zero, the
  safe direction).

Rate sources (`HOT_RATE_SOURCE`): `prometheus` (default; `HOT_PROM_QUERY`, default
`sum by (tenant) (rate(ep_ratelimit_requests_total{decision="allowed"}[30s]))`, tenants folded into `__other__` past
`TENANT_LABEL_MAX` are skipped) or `redis` (the Stage 5 usage counters `usage:{tenant}:<day>`, field `allowed`, read as
a difference over time). Both count requests that passed the limit check.

`GET /hot-detector` (leader, threshold, streaks, last run, recent decisions); metrics `ep_hot_tenants{source}`,
`ep_hot_detect_decisions_total{decision}` (salt | unsalt | noop | error | skipped), `ep_hot_detect_leader`.

## Known limit: buckets share partitions

The producer's partitioner hashes the K bucket keys like any keys, so two buckets can land on the same partition. With
K = P the expected number of distinct partitions is `P(1 - (1 - 1/P)^K)`, about 66 % of P for K = P = 8 (63 % as P grows). Measured: K = 8 over 8
partitions used 5 partitions, the busiest carrying 40 % of the tenant. A larger K (2-4 x the partition count)
narrows the gap; choosing the partition explicitly (`(base + bucket) mod P`) would close it. ADR 0026 weighs
the options and records the choice (salting kept; the golden runs used 6 of 8 partitions at K = 8 and 16).
