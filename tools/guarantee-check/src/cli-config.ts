// Which stamped reports guarantee-check requires (docs/generated/test-reports/<suite>.json). A module of its own so the
// unit tests can import it without running the CLI.
// S3-F9: ingest-api-e2e, correctness. S4-F9: sink-clickhouse-e2e replaced consumer-sink-e2e. S4-F10: the stream suites
// (unit + property, e2e), the processor's checkpoint integration tests and the query API.
// S5 (step 11): G19 to G25. ingest-api-e2e (limiter failure, G21) and correctness (rate limit, cache invalidation,
// the rule-engine and notifier crash points) already run; new: the limiter and SSRF unit tables, tests/rules (rule
// engine, notifier, webhook security) and tests/isolation (multi-node, noisy neighbor).
// S6 (step 10): G26 to G33. tests/sharding (read routing, partitioning, Redis rings, shard directory) and
// tests/migration (tenant migration, fencing, rebalance); the salted golden and ordering tests run in stream-e2e.
export const REQUIRED_SUITES = [
  'sink-clickhouse-e2e', 'ingest-api-e2e', 'correctness', 'stream-unit', 'stream-e2e', 'processor-int', 'query-api-e2e',
  'ratelimit-unit', 'ssrf-guard-unit', 'rules-e2e', 'isolation-e2e', 'sharding-int', 'migration-int',
];
