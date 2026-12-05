// What partition-maint maintains (Stage 6, step 3b, S6-F1): per table its key, granularity, how far ahead partitions
// exist, how long data is kept, and what must be true before a partition may be dropped. The tables and keys are the
// ones of step 3a (docs/postgres-notes.md "Time partitioning", ADR 0022).
//
//   database role 'shard'   every tenant shard (the core database is shard s1 too): outbox, alert_transitions,
//                           action_log, webhook_security_audit
//   database role 'core'    the core database only: dlq_meta
//   database role 'directory'  pg-directory (step 5b): its outbox (config.changed kind=shard_map | ring)
//
// PARTITION_MAINT_SPECS (JSON array of TableSpec) replaces the defaults: tests and the crash matrix point the service
// at throw-away tables.

import type { Granularity } from './periods.js';

export type Safety = 'none' | 'outbox_unpublished' | 'dlq_unreplayed';
export type DbRole = 'core' | 'shard' | 'directory';

export interface TableSpec {
  table: string;
  /** Partition key column (timestamptz). */
  key: string;
  granularity: Granularity;
  /** Periods kept ahead of now (partitions exist for now .. now + premake periods). */
  premake: number;
  /** A partition is dropped once its newest possible row is older than this. */
  retentionDays: number;
  /**
   * What must hold before a drop: outbox_unpublished = no unpublished row in it (the relay has not published it yet);
   * dlq_unreplayed = no dead letter in it waiting for replay, unless older than hardRetentionDays.
   */
  safety: Safety;
  hardRetentionDays?: number;
  roles: DbRole[];
}

export const DEFAULT_SPECS: readonly TableSpec[] = [
  { table: 'outbox', key: 'created_at', granularity: 'day', premake: 7, retentionDays: 7, safety: 'outbox_unpublished', roles: ['shard', 'directory'] },
  { table: 'alert_transitions', key: 'window_start', granularity: 'month', premake: 3, retentionDays: 395, safety: 'none', roles: ['shard'] },
  { table: 'action_log', key: 'window_start', granularity: 'month', premake: 3, retentionDays: 183, safety: 'none', roles: ['shard'] },
  { table: 'webhook_security_audit', key: 'at', granularity: 'month', premake: 3, retentionDays: 90, safety: 'none', roles: ['shard'] },
  { table: 'dlq_meta', key: 'source_ts', granularity: 'month', premake: 3, retentionDays: 90, safety: 'dlq_unreplayed', hardRetentionDays: 365, roles: ['core'] },
];

const IDENT = /^[a-z_][a-z0-9_]{0,40}$/;

export function validateSpecs(specs: unknown): TableSpec[] {
  if (!Array.isArray(specs) || specs.length === 0) throw new Error('PARTITION_MAINT_SPECS: a non-empty JSON array');
  const seen = new Set<string>();
  return specs.map((s: any, i) => {
    const where = `PARTITION_MAINT_SPECS[${i}]`;
    if (!s || typeof s !== 'object') throw new Error(`${where}: an object`);
    if (!IDENT.test(s.table) || !IDENT.test(s.key)) throw new Error(`${where}: table and key must be plain lower-case identifiers`);
    if (s.granularity !== 'day' && s.granularity !== 'month') throw new Error(`${where}: granularity day | month`);
    if (!Number.isInteger(s.premake) || s.premake < 1 || s.premake > 400) throw new Error(`${where}: premake 1..400`);
    if (!(typeof s.retentionDays === 'number' && s.retentionDays > 0)) throw new Error(`${where}: retentionDays > 0`);
    const safety: Safety = s.safety ?? 'none';
    if (!['none', 'outbox_unpublished', 'dlq_unreplayed'].includes(safety)) throw new Error(`${where}: safety none | outbox_unpublished | dlq_unreplayed`);
    const roles: DbRole[] = s.roles ?? ['shard'];
    if (!roles.every((r) => r === 'core' || r === 'shard' || r === 'directory')) throw new Error(`${where}: roles core | shard | directory`);
    if (seen.has(s.table)) throw new Error(`${where}: table ${s.table} twice`);
    seen.add(s.table);
    return { table: s.table, key: s.key, granularity: s.granularity, premake: s.premake, retentionDays: s.retentionDays, safety, hardRetentionDays: s.hardRetentionDays, roles };
  });
}
