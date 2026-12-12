# Runbook: Redis ring nodes, add, drain, remove (S6-F5)

**What it is:** limiter buckets live on the `limiter` ring (`redis-rl-1..3`, spare `redis-rl-4`, `noeviction`), the
config cache L2 on the `cache` ring (`redis-cache-1..2`, spare `redis-cache-3`, `allkeys-lru`). Every service
(ingest-api, query-api, rule-engine) routes a key to its node with the hash ring and follows the memberships in
`pg-directory` (`ring_membership`, step 5b): a change is applied at once on `config.changed kind=ring`, or within
`RING_POLL_MS` (2 s) by the poll. `RING_SOURCE=file` (and `ARGS="... --source file"`) uses the step 5a rings file
`.run/redis-rings.json` instead. Design: [ADR 0023](../adr/0023-redis-client-side-sharding.md).

```bash
make ring-show                                              # epochs, share of the ring, keys per node
make ring ARGS="add --ring limiter --node redis-rl-4"       # every change: epoch + 1, atomically
make redis-ring-cli NODE=rl-4 PORT=6404 ARGS="dbsize"
curl -s localhost:8000/debug/cache | jq .ring               # what one process routes with (cache ring)
curl -s localhost:8000/metrics | grep -E '^ep_ring_epoch|^ep_ratelimit_breaker_state'   # epoch, worst breaker
curl -s localhost:8000/readyz                               # when not ready: limiter.breakers per node
```

Dashboard: Grafana *EventPulse Stage 6 - Redis rings* (`infra/observability/dashboards/stage-6/ring.json`).

## Before any change

- One change per window: wait `RING_DUAL_READ_WINDOW_MS` (60 s) after the previous change (two windows do not stack:
  state two epochs behind is not looked for).
- The node must be up and reachable from every service (address in the file; `REDIS_RING_ADDRESSES` overrides).
- Every process on the same epoch (panel *Membership epoch per process*, alert `RingMembershipSkew`).

## Add a node

```bash
make ring ARGS="add --ring limiter --node redis-rl-4"
```

- ~1/(N+1) of the tenants move to the new node, only to it.
- `dual-read` (default): each moved tenant's bucket is moved on its first request (`ep_limiter_state_migrated_total`
  `migrated`); no tenant gets a fresh burst. Cache: misses on the new node are read from the old owner and adopted
  (`ep_cache_l2_reshard_fallback_total{result="hit"}`), no origin load for them.
- `immediate`: moved tenants start with a full bucket (one extra burst each, `ep_limiter_state_reset_total`); moved
  cache keys are origin loads (bounded by single-flight and `CACHE_ORIGIN_CONCURRENCY`).
- Watch: lookups now reach the new node; `migrate_error` stays 0; origin load (cache ring) flat.

## Drain and remove a node

```bash
make ring ARGS="drain --ring limiter --node redis-rl-1 --move --remove"
```

1. `drain`: the node leaves the write ring (epoch + 1); reads still find it.
2. waits `2 x RING_POLL_MS + 1 s` so every service applied it (`--settle-ms` to change);
3. the mover walks the node (`SCAN`) and moves every key group to its new owner (`ep_ring_drain_keys_remaining`);
   live traffic moves the active tenants on first touch meanwhile;
4. `--remove` when the node is empty (two empty passes in a row); otherwise it stops at `--deadline-ms` (10 min) and
   leaves the node draining. Re-run `make ring ARGS="move --ring limiter --node redis-rl-1"`.

`remove` without draining refuses a node that holds keys; `--force` removes it anyway (its buckets reset, its cache
keys go cold). For the cache ring that is acceptable (`--force` = the `immediate` outcome).

## Rollback

The epoch only goes up: apply the inverse change.

| Done | Undo |
| --- | --- |
| `add X` | `drain X --move --remove` (or `remove X --force` within the window: the old owners still have most state) |
| `drain X` | `activate X` |
| `remove X` | `add X` (its keys moved away; dual-read brings active tenants back on first touch) |

`make ring-reset` puts the seed nodes back with a newer epoch.

## Node down

Alert `RedisRingNodeDown`. Only that node's tenants / keys are affected: the limiter's breaker for that node opens and
its tenants follow `LIMITER_FAILURE_POLICY` (ingest: `local`, actions: `open`); cache keys on it are origin loads. The
other nodes keep exact decisions (`/readyz` stays ready unless the policy is `closed` and the limiter breaker is open).
Bring the node back (`docker compose ... up -d redis-rl-2`); its buckets are gone (no persistence): its tenants start
with a full bucket, at most one burst each. If it cannot come back: `make ring ARGS="remove --ring limiter --node
redis-rl-2 --force"`.

## Skew

Alert `RingMembershipSkew`: a process routes with an older epoch for 5 min. It writes moved tenants to their old owner:
those tenants can be over-admitted up to one burst while it lags. Its log says why (`membership from directory not applied`:
the directory unreachable, a node without an address). Fix it or restart the process.

## Conflict

Alert `RingMembershipConflict`: someone changed a membership without bumping the epoch (by hand, in the directory or
the rings file). Processes ignore it. Make every change with `make ring` (it bumps the epoch); the directory refuses an
epoch that is not above the stored one.

## State move failing

Alert `LimiterStateMoveFailing`: moved tenants could not take their bucket along (the old or the new owner failing
during the window). Each starts with a full bucket. Check both nodes (`make ring-show`), then the window ends by
itself (60 s).

## On Kubernetes (Stage 7)

The `make` targets above talk to the compose host ports. Against the k3d cluster (or the cloud, with its context) the
same checks are:

| Compose | Kubernetes |
| --- | --- |
| make ring-show / ring (shard-migrator) | run the tool in the cluster: `kubectl --context k3d-eventpulse -n ep-app run ring-show --rm -it --restart=Never --image=k3d-ep-registry.localhost:5005/eventpulse/shard-migrator:<tag> --env DIRECTORY_URL=... -- ring show` (DIRECTORY_URL from the `ep-db` Secret) |
| a new ring node | raise `rings.<ring>.spares` in `deploy/helm/environments/<env>/env.yaml.gotmpl` (ep-data renders the node, ep-jobs its address), apply, then `ring add` |
| make redis-ring-cli | `kubectl --context k3d-eventpulse -n ep-data exec -it redis-rl-1-0 -c redis -- redis-cli` |

Logs of any service: `kubectl --context k3d-eventpulse -n ep-app logs deploy/<service> --tail 200`, or Loki `{service="<service>"}` in Grafana.
