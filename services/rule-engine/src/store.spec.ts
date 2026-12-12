// Stage 9 (S9-F7): RuleStore.persist writes one alerts.changed outbox row per NEWLY inserted transition, in the same
// transaction; a replayed transition (ON CONFLICT DO NOTHING) writes none; a deleted rule's last transition is
// followed by a tombstone. A fake pg client: alert_transitions keeps its primary keys, outbox inserts are recorded.
import { alertChanged, RuleStore } from './store.js';
import type { TenantTransition } from './evaluator.js';

function fakePool() {
  const transitions = new Set<string>();
  const outbox: { topic: string; key: string; payload: Buffer | null; headers: Record<string, string> }[] = [];
  const log: string[] = [];
  let pending: typeof outbox = [];
  let pendingT: string[] = [];
  const client = {
    async query(sql: string, v: any[] = []) {
      const s = sql.trim();
      log.push(s.split(/\s+/).slice(0, 3).join(' '));
      if (s === 'BEGIN') return { rows: [], rowCount: 0 };
      if (s === 'COMMIT') {
        for (const k of pendingT) transitions.add(k);
        outbox.push(...pending);
        pending = [];
        pendingT = [];
        return { rows: [], rowCount: 0 };
      }
      if (s === 'ROLLBACK') {
        pending = [];
        pendingT = [];
        return { rows: [], rowCount: 0 };
      }
      if (s.startsWith('INSERT INTO alert_transitions')) {
        const k = `${v[0]}|${v[1]}|${v[2]}|${v[3]}`;
        if (transitions.has(k) || pendingT.includes(k)) return { rows: [], rowCount: 0 };
        pendingT.push(k);
        return { rows: [], rowCount: 1 };
      }
      if (s.startsWith('SELECT txid_current_if_assigned')) return { rows: [{ xid: '1' }], rowCount: 1 };
      if (s.startsWith('INSERT INTO outbox')) {
        pending.push({ topic: v[1], key: v[2], payload: v[3], headers: JSON.parse(v[4]) });
        return { rows: [{ id: String(outbox.length + pending.length) }], rowCount: 1 };
      }
      return { rows: [], rowCount: 1 }; // pg_notify, offsets
    },
    release() {},
  };
  return { pool: { connect: async () => client } as any, transitions, outbox, log };
}

const tr = (o: Partial<TenantTransition> = {}): TenantTransition => ({
  rule_id: 'r_01', alert_id: 'r_01:1000', transition: 'FIRING', seq: 2, window_start: 1000, window_end: 61000, value: 12, threshold: 10, action: true,
  tenant_id: 'acme', endpoint_id: 'e_1', severity: 'critical', rule_version: 3, rule_name: 'orders spike', ...o,
});
const OUT = { topic: 'actions.pending', encode: () => Buffer.from('a'), alerts: { topic: 'alerts.changed', encode: (a: any) => Buffer.from(JSON.stringify(a)) } };

describe('RuleStore.persist and alerts.changed (Stage 9)', () => {
  it('one outbox row per inserted transition, in order, key tenant|rule_id; a replay writes none', async () => {
    const f = fakePool();
    const store = new RuleStore(f.pool, 'aggregates.out');
    const ts = [tr({ transition: 'PENDING', seq: 1, threshold: 10 }), tr()];
    const r = await store.persist(ts, [], [], OUT);
    expect(r.transitions).toHaveLength(2);
    expect(f.outbox.map((o) => [o.topic, o.key, o.headers.transition])).toEqual([['alerts.changed', 'acme|r_01', 'PENDING'], ['alerts.changed', 'acme|r_01', 'FIRING']]);
    const rec = JSON.parse(f.outbox[1].payload!.toString());
    expect(rec).toMatchObject({ tenant_id: 'acme', rule_id: 'r_01', rule_name: 'orders spike', rule_version: 3, alert_id: 'r_01:1000', seq: 2, transition: 'FIRING', state: 'FIRING', window_start: 1000, window_end: 61000, value: 12, threshold: 10, reason: null, severity: 'critical' });
    // replay of the same transitions (a restart re-read the windows): no rows, no records
    const again = await store.persist(ts, [], [], OUT);
    expect(again.transitions).toEqual([]);
    expect(f.outbox).toHaveLength(2);
    // a new one after it
    await store.persist([tr({ transition: 'RESOLVED', seq: 3, value: 2, threshold: 8 })], [], [], OUT);
    expect(f.outbox.map((o) => o.headers.transition)).toEqual(['PENDING', 'FIRING', 'RESOLVED']);
  });

  it('a deleted rule: its last transition, then a tombstone under the same key; nothing for a rule only disabled', async () => {
    const f = fakePool();
    const store = new RuleStore(f.pool, 'aggregates.out');
    await store.persist([tr({ transition: 'RESOLVED', seq: 3, reason: 'rule_disabled', ruleDeleted: true }), tr({ rule_id: 'r_02', alert_id: 'r_02:1', transition: 'PENDING_CANCELLED', seq: 2, reason: 'rule_disabled' })], [], [], OUT);
    expect(f.outbox.map((o) => [o.key, o.headers.kind, o.payload === null])).toEqual([
      ['acme|r_01', 'alert_changed', false],
      ['acme|r_02', 'alert_changed', false],
      ['acme|r_01', 'alert_tombstone', true],
    ]);
    expect(JSON.parse(f.outbox[1].payload!.toString())).toMatchObject({ transition: 'PENDING_CANCELLED', state: 'OK', reason: 'rule_disabled' });
  });

  it('a crash before commit leaves no record (same transaction): nothing without its transition row', async () => {
    const f = fakePool();
    const store = new RuleStore(f.pool, 'aggregates.out');
    await expect(store.persist([tr()], [], [], OUT, () => { throw new Error('CRASH'); })).rejects.toThrow('CRASH');
    expect(f.transitions.size).toBe(0);
    expect(f.outbox).toEqual([]);
    await store.persist([tr()], [], [], OUT); // the restarted engine writes both
    expect(f.transitions.size).toBe(1);
    expect(f.outbox).toHaveLength(1);
  });

  it('RULE_ALERTS_TOPIC=off (no alerts in the outbox config): no records', async () => {
    const f = fakePool();
    await new RuleStore(f.pool, 'aggregates.out').persist([tr()], [], [], { topic: 'actions.pending', encode: () => Buffer.from('a') });
    expect(f.outbox).toEqual([]);
  });

  it('alertChanged: reason rule_changed wins over rule_disabled; state after each transition', () => {
    expect(alertChanged(tr({ transition: 'RESOLVED', changeReason: 'rule_changed' }), 5).reason).toBe('rule_changed');
    expect(['PENDING', 'PENDING_CANCELLED', 'FIRING', 'RESOLVED'].map((t) => alertChanged(tr({ transition: t as any }), 5).state)).toEqual(['PENDING', 'OK', 'FIRING', 'RESOLVED']);
  });
});
