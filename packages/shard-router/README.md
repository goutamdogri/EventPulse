# @eventpulse/shard-router

Stage 6 (S6-F5, step 5b): the shard directory and the router. Design, refresh, outage behaviour:
[docs/shard-directory.md](../../docs/shard-directory.md).

- `DirectoryStore`: every read and write of `pg-directory`; `change()` = the change + map epoch + audit + outbox
  (`config.changed kind=shard_map | ring`) in one transaction; `placeTenant` (idempotent), shards, overrides, rings.
- `ShardRouter`: the cached map; `shardFor` (placement), `targetShardFor` (override > placement > ring),
  `placeNewTenant`, `resolve` (cache miss), `pool(shard, txn|session|read)`, `withTenantTx` (retries once on
  SQLSTATE `EP001`, a fenced tenant), `read` (step 2b routing per shard), `onEvent` / `poll`, metrics.
- `defaultShards(env)`: the compose shards (`shard-migrator directory seed`).

Tests: `src/router.spec.ts` (precedence, weights, stale events, directory down, idempotent placement) and
`tests/sharding/test/shard-directory.int-spec.ts` (real directory, relay, Kafka, Toxiproxy, admin endpoints).
