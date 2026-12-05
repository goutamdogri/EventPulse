// Stage 6 (step 3a, S6-F1): the growing tables are range-partitioned by time on every database that holds them, the
// partition key is in every primary key and unique constraint, the dedup paths still dedup (with the production SQL),
// pruning is visible in EXPLAIN, and the DEFAULT partition catches a period that has no partition yet.
// Runs against the TEST databases; every row it writes is removed again.

import pg from 'pg';
import { resolveTargets } from '@eventpulse/pg-migrate/targets';
import { DLQ_META_INSERT, dlqMetaColumns, originOf } from '@eventpulse/sink-common';
import { LOCK_SQL, MARK_SQL } from '@eventpulse/outbox';

const shards = resolveTargets('shards', 'test');
const core = shards.find((t) => t.id === 's1')!.url;

const TENANT_PARTITIONED: Record<string, { key: string; gran: 'day' | 'month' }> = {
  outbox: { key: 'created_at', gran: 'day' },
  alert_transitions: { key: 'window_start', gran: 'month' },
  action_log: { key: 'window_start', gran: 'month' },
  webhook_security_audit: { key: 'at', gran: 'month' },
};

async function withClient<T>(url: string, fn: (c: pg.Client) => Promise<T>): Promise<T> {
  const c = new pg.Client({ connectionString: url });
  await c.connect();
  try {
    return await fn(c);
  } finally {
    await c.end();
  }
}

/** Every relation a plan reads (Relation Name of every node). */
function relations(plan: any): string[] {
  const out: string[] = [];
  const walk = (n: any) => {
    if (n['Relation Name']) out.push(n['Relation Name']);
    for (const k of n.Plans ?? []) walk(k);
  };
  walk(plan[0].Plan);
  return out;
}

describe('time partitioning (S6-F1)', () => {
  it('[G27.keys-in-constraints] every growing table is partitioned on every shard (and dlq_meta on core), with a DEFAULT partition and the key in every PK / UNIQUE', async () => {
    const check = async (url: string, table: string, key: string) =>
      withClient(url, async (c) => {
        const rel = await c.query("SELECT relkind, pg_get_partkeydef(oid) AS pk FROM pg_class WHERE oid = to_regclass($1)", [table]);
        expect(rel.rows[0], `${table}`).toMatchObject({ relkind: 'p', pk: `RANGE (${key})` });
        const def = await c.query("SELECT count(*)::int AS n FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = to_regclass($1) AND pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT'", [table]);
        expect(def.rows[0].n, `${table} default partition`).toBe(1);
        const uniq = await c.query("SELECT conname, pg_get_constraintdef(oid) AS d FROM pg_constraint WHERE conrelid = to_regclass($1) AND contype IN ('p', 'u')", [table]);
        expect(uniq.rows.length).toBeGreaterThan(0);
        for (const u of uniq.rows) expect(u.d, `${table}.${u.conname}`).toContain(key);
      });
    for (const s of shards) for (const [t, { key }] of Object.entries(TENANT_PARTITIONED)) await check(s.url, t, key);
    await check(core, 'dlq_meta', 'source_ts');
  });

  it('pruning: a query with the partition key reads one partition, without it every partition', async () => {
    await withClient(core, async (c) => {
      const range = (await c.query<{ plan: any }>(`EXPLAIN (FORMAT JSON) SELECT * FROM alert_transitions WHERE window_start >= '2026-12-05' AND window_start < '2026-12-06'`)).rows[0];
      expect(relations((range as any)['QUERY PLAN'])).toEqual(['alert_transitions_p202612']);
      const all = relations((await c.query(`EXPLAIN (FORMAT JSON) SELECT * FROM alert_transitions WHERE tenant_id = 'x'`)).rows[0]['QUERY PLAN']);
      const parts = (await c.query("SELECT count(*)::int AS n FROM pg_inherits WHERE inhparent = 'alert_transitions'::regclass")).rows[0].n;
      expect(all.length).toBe(parts); // every partition, the default one included
      // the relay's mark (packages/outbox MARK_SQL): only the batch's day partitions
      const mark = relations((await c.query(`EXPLAIN (FORMAT JSON) ${MARK_SQL.replace('$1::bigint[]', "'{1,2}'::bigint[]").replace('$2::timestamptz[]', "'{2026-12-05T10:00:00Z,2026-12-05T11:00:00Z}'::timestamptz[]")}`)).rows[0]['QUERY PLAN']);
      expect([...new Set(mark)].sort()).toEqual(['outbox', 'outbox_p20261205']);
    });
  });

  it('[G27.transition-dedup] dedup unchanged: the same transition twice is one row (rule engine SQL), in its window\'s partition', async () => {
    await withClient(core, async (c) => {
      const ins = `INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold, reason)
                   VALUES ($1, $2, 1, 'FIRING', 'part-test', $3, $4, 1, 1, null) ON CONFLICT DO NOTHING`;
      const args = ['r_part_test', 'r_part_test:1', new Date('2026-12-07T10:00:00Z'), new Date('2026-12-07T10:01:00Z')];
      try {
        expect((await c.query(ins, args)).rowCount).toBe(1);
        expect((await c.query(ins, args)).rowCount).toBe(0); // a replay (later, any time): same row
        const r = await c.query("SELECT tableoid::regclass::text AS p FROM alert_transitions WHERE rule_id = 'r_part_test'");
        expect(r.rows).toEqual([{ p: 'alert_transitions_p202612' }]);
      } finally {
        await c.query("DELETE FROM alert_transitions WHERE rule_id = 'r_part_test'");
      }
    });
  });

  it('[G27.action-dedup] dedup unchanged: one action is one action_log row however often it is attempted (notifier SQL), whatever the wall time', async () => {
    await withClient(core, async (c) => {
      // the notifier's beginAttempt: the partition key is the action's window start, not now()
      const begin = `INSERT INTO action_log (idempotency_key, window_start, action_id, endpoint_id, tenant_id, status, attempts, first_attempt_at)
                     VALUES ($1, $5, $2, $3, $4, 'delivering', 1, now())
                     ON CONFLICT (idempotency_key, window_start) DO UPDATE SET attempts = action_log.attempts + 1, status = 'delivering', updated_at = now()
                       WHERE action_log.status <> 'delivered' RETURNING attempts`;
      const args = ['part-test:key', 'a_PARTTEST', 'e_PARTTEST', 'part-test', new Date('2026-11-20T10:00:00Z')];
      try {
        expect((await c.query(begin, args)).rows[0].attempts).toBe(1);
        expect((await c.query(begin, args)).rows[0].attempts).toBe(2);
        await c.query("UPDATE action_log SET status = 'delivered' WHERE idempotency_key = 'part-test:key' AND window_start = $1", [args[4]]);
        expect((await c.query(begin, args)).rowCount).toBe(0); // delivered: a duplicate message is skipped
        const r = await c.query("SELECT tableoid::regclass::text AS p, count(*) OVER () AS n FROM action_log WHERE idempotency_key = 'part-test:key'");
        expect(r.rows).toEqual([{ p: 'action_log_p202611', n: '1' }]);
      } finally {
        await c.query("DELETE FROM action_log WHERE idempotency_key = 'part-test:key'");
      }
    });
  });

  it('[G27.dlq-dedup] dedup unchanged: the same source record dead-lettered twice, a day apart, is one dlq_meta row (sink SQL)', async () => {
    const ctx = { sourceTopic: 'part-test.raw', groupId: 'g' };
    const letter = { raw: { partition: 3, offset: '987654', timestamp: String(Date.parse('2026-12-02T08:00:00Z')), key: null, value: Buffer.from('x') }, errorClass: 'PERMANENT_RECORD' as const, errorCode: 'c', errorMessage: 'm', attempts: 0 };
    const published = (failedAt: Date, dlqOffset: string) => [{ letter, origin: originOf(letter as never, ctx, failedAt), failedTopic: 'part-test.raw', dlqTopic: 'part-test.dlq', dlqPartition: 0, dlqOffset, failedAt }];
    await withClient(core, async (c) => {
      try {
        const first = await c.query(DLQ_META_INSERT, dlqMetaColumns(published(new Date('2026-12-02T09:00:00Z'), '1') as never));
        const again = await c.query(DLQ_META_INSERT, dlqMetaColumns(published(new Date('2026-12-03T09:00:00Z'), '2') as never)); // re-published after a crash
        expect([first.rowCount, again.rowCount]).toEqual([1, 0]);
        const r = await c.query("SELECT tableoid::regclass::text AS p, source_ts FROM dlq_meta WHERE source_topic = 'part-test.raw'");
        expect(r.rows).toEqual([{ p: 'dlq_meta_p202612', source_ts: new Date('2026-12-02T08:00:00Z') }]);
      } finally {
        await c.query("DELETE FROM dlq_meta WHERE source_topic = 'part-test.raw'");
      }
    });
  });

  it('[G27.default-partition] a period without a partition lands in the DEFAULT partition (writes never fail); sequences continue across the conversion', async () => {
    await withClient(core, async (c) => {
      try {
        await c.query(`INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end) VALUES ('r_part_far', 'r_part_far:1', 1, 'FIRING', 'part-test', '2031-01-01', '2031-01-01 00:01')`);
        expect((await c.query("SELECT tableoid::regclass::text AS p FROM alert_transitions WHERE rule_id = 'r_part_far'")).rows).toEqual([{ p: 'alert_transitions_default' }]);
        const before = BigInt((await c.query('SELECT last_value FROM outbox_id_seq')).rows[0].last_value);
        const id = BigInt((await c.query(`INSERT INTO outbox (aggregate_id, topic, msg_key, payload) VALUES ('part-test', 'part-test.topic', 'k', '\\x00') RETURNING id`)).rows[0].id);
        expect(id).toBeGreaterThan(before);
      } finally {
        await c.query("DELETE FROM alert_transitions WHERE rule_id = 'r_part_far'");
        await c.query("DELETE FROM outbox WHERE aggregate_id = 'part-test'");
      }
    });
  });

  it('the relay\'s LOCK -> MARK marks the row it locked (created_at matched as exact text: a JS Date drops microseconds)', async () => {
    await withClient(core, async (c) => {
      try {
        const id = (await c.query(`INSERT INTO outbox (aggregate_id, topic, msg_key, payload) VALUES ('part-test', 'part-test.topic', 'k', '\\x00') RETURNING id`)).rows[0].id;
        await c.query('BEGIN');
        const rows = (await c.query(LOCK_SQL, [[id]])).rows;
        expect(rows).toHaveLength(1);
        // what a Date round trip would send: matches nothing (the bug this test guards)
        expect((await c.query(MARK_SQL, [[id], [rows[0].created_at]])).rowCount).toBe(0);
        expect((await c.query(MARK_SQL, [[id], [rows[0].created_key]])).rowCount).toBe(1);
        await c.query('COMMIT');
      } finally {
        await c.query('ROLLBACK').catch(() => undefined);
        await c.query("DELETE FROM outbox WHERE aggregate_id = 'part-test'");
      }
    });
  });
});
