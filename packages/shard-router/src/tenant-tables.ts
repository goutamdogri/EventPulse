// The tenant tables of a shard, in ONE place (Stage 6, step 6a, S6-F6). Used by the capture trigger installer
// (db/shard-migrations 0005 mirrors this list; tests/sharding checks they agree), the migrator's copier and catch-up,
// the verifier (step 6b), the schema-parity test and the sharding lint.
//
// Order = foreign-key order: a parent before its children (copy and upsert in this order, delete in reverse).

export interface TenantTable {
  table: string;
  /** Primary key columns, in key order (the copy cursor and the upsert conflict target). */
  pk: readonly string[];
  /** A sequence-backed column: the target's sequence is moved above the copied maximum. */
  sequence?: { column: string; name: string };
  /** Partitioned by time (step 3a): the partition key is part of the primary key. */
  partitioned?: boolean;
}

export const TENANT_TABLES: readonly TenantTable[] = [
  { table: 'tenants', pk: ['tenant_id'] },
  { table: 'tenant_config', pk: ['tenant_id'] },
  { table: 'tenant_limits', pk: ['tenant_id'] },
  { table: 'webhook_endpoints', pk: ['endpoint_id'] },
  { table: 'api_keys', pk: ['key_hash'] },
  { table: 'rules', pk: ['rule_id'] },
  { table: 'alerts', pk: ['rule_id', 'alert_key'] },
  { table: 'alert_transitions', pk: ['rule_id', 'alert_id', 'seq', 'window_start'], partitioned: true },
  { table: 'actions', pk: ['action_id'] },
  { table: 'action_log', pk: ['idempotency_key', 'window_start'], partitioned: true },
  { table: 'endpoint_breaker_state', pk: ['endpoint_id', 'instance'] },
  { table: 'webhook_security_audit', pk: ['id', 'at'], partitioned: true, sequence: { column: 'id', name: 'webhook_security_audit_id_seq' } },
];

/** Shard tables that are NOT a tenant's data to move, and why (checked by the schema-parity test). */
export const NOT_MIGRATED: Readonly<Record<string, string>> = {
  outbox: 'events of the source shard, published by its relay; a moved tenant\'s new events go to the target\'s outbox',
  rule_engine_offsets: 'the rule engine\'s offsets of that shard (no tenant column)',
  rule_engine_owners: 'the rule engine\'s partition claims on that shard (Stage 7 step 6c fencing; no tenant column)',
  migration_changelog: 'the migrator\'s own capture of this shard',
  migration_capture: 'the migrator\'s own capture of this shard',
  tenant_fence: 'the fence of this shard (step 6b): written by the migrator, it outlives the tenant\'s rows here',
};

/** Every table holding tenant rows on a shard (the migrated ones and the outbox): the sharding lint's list. */
export const TENANT_SCOPED_TABLE_NAMES: readonly string[] = [...TENANT_TABLES.map((t) => t.table), 'outbox', 'rule_engine_offsets', 'rule_engine_owners'];

export function tenantTable(name: string): TenantTable {
  const t = TENANT_TABLES.find((x) => x.table === name);
  if (!t) throw new Error(`${name} is not a tenant table (packages/shard-router/src/tenant-tables.ts)`);
  return t;
}
