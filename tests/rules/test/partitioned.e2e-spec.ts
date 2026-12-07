// Stage 7 step 6c (S7-F4): a rule engine that can scale. aggregates.out is partitioned by tenant (the processor sets
// partition = murmur2(tenant) mod P); every engine instance is a member of one consumer group and evaluates the
// tenants of the partitions it owns; every write is fenced by the instance's claim of those partitions.
//
//   store       the claim CAS: a second claim bumps the generation; a write under the old claim is rolled back
//               (FencedError), nothing of it committed; the new owner's write goes through
//   golden      6 tenants (one per partition of a 6-partition topic), the Stage 5 golden script each: with 1 and with 3
//               engines every transition and every action exactly once
//   rebalance   3 engines; half the stream; one engine killed (SIGKILL: its partitions move after the session timeout)
//               and one stopped (SIGTERM: they move at once); the rest of the stream -> exactly the golden, no double,
//               no missed fire
//   zombie      2 engines; one is holding a write (debug hold) when it is paused (SIGSTOP); the group moves its
//               partitions, the other engine claims them and writes the golden; the paused one resumes and its held
//               write is fenced (ep_rule_engine_fenced_writes_total > 0), no duplicate transition or action
import { randomUUID } from 'node:crypto';
import { metricValue } from '../../correctness/src/outbox.js';
import { sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { FencedError, RuleStore } from '../../../services/rule-engine/src/store.js';
import { RulesLane, WINDOWS, golden, interleave, probes, produce, script, stats, tenantOnPartition } from '../src/harness.js';
import type { Row } from '../src/harness.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';

const P = 6;
const strip = (rs: Row[]) => rs.map(({ reason: _r, ...x }) => x);
const key = (rs: Row[]) => JSON.stringify(strip(rs));

interface Tenant {
  tenant: string;
  want: Row[];
}

/**
 * A lane on a 6-partition topic with one tenant per partition (the lane's own tenant is not used by the engines). Every
 * partition is primed with a probe (no watermark) BEFORE any engine starts: a partition empty at assignment is ignored
 * by the evaluation watermark until it delivers (EvalWatermark), so the partition read first would close the others'
 * windows (engines started before the data; the Stage 5 tests produce first).
 */
async function sixTenantLane(): Promise<{ l: RulesLane; tenants: Tenant[] }> {
  const l = await RulesLane.create({ partitions: P });
  const tag = randomUUID().slice(0, 6);
  const tenants: Tenant[] = [];
  for (let p = 0; p < P; p++) {
    const t = await l.tenantWithRules(tenantOnPartition(`pr_${tag}_${p}_`, p, P));
    tenants.push({ tenant: t.tenant, want: golden(t.rules) });
  }
  await produce(l.topic, probes(-1, P, null)); // no watermark: holds every partition, closes nothing
  return { l, tenants };
}

/**
 * RULE_IDLE_PARTITION_MS 10 min: produce() writes one partition after the other, and engines wait for ownership
 * before the stream starts; a partition silent for the harness's 3 s would stop holding the watermark meanwhile.
 */
const envOf = (tenants: Tenant[], extra: Record<string, string> = {}) => ({ RULE_TENANTS: tenants.map((t) => t.tenant).join(','), RULE_IDLE_PARTITION_MS: '600000', LOG_ENABLED: 'true', ...extra });

/** The script of every tenant, windows [from, to), merged by watermark (one processor's order). */
const stream = (tenants: Tenant[], from = 0, to = WINDOWS) => interleave(...tenants.map((t) => script(t.tenant, P, [from, to])));

async function waitAllGolden(l: RulesLane, tenants: Tenant[], timeoutMs = 90_000): Promise<Row[][]> {
  const until = Date.now() + timeoutMs;
  let got: Row[][] = [];
  while (Date.now() < until) {
    got = await Promise.all(tenants.map((t) => l.transitionsOf(t.tenant)));
    if (got.every((g, i) => key(g) === key(tenants[i].want))) {
      await sleep(2_000); // nothing more arrives
      got = await Promise.all(tenants.map((t) => l.transitionsOf(t.tenant)));
      if (got.every((g, i) => key(g) === key(tenants[i].want))) return got;
    }
    await sleep(300);
  }
  return got;
}

async function expectExactlyGolden(l: RulesLane, tenants: Tenant[], engines: NodeProcess[] = []) {
  const got = await waitAllGolden(l, tenants);
  const diag: string[] = [];
  for (const [i, e] of engines.entries()) {
    const m = await fetch(e.url('/metrics')).then((r) => r.text()).catch(() => '');
    const st = await stats(e).catch(() => null);
    diag.push(`--- engine ${i} metrics\n${m.split('\n').filter((x) => /^ep_rule_(records|suppressed|late|ticks|evaluations)/.test(x)).join('\n')}\nstats partitions ${JSON.stringify(st?.partitions)} positions ${JSON.stringify(st?.positions)} saved ${JSON.stringify(st?.saved_offsets)}`);
  }
  const logs = () => diag.join('\n') + '\n' + engines.map((e, i) => `--- engine ${i}\n${e.log.join('').slice(-3000)}`).join('\n');
  for (let i = 0; i < tenants.length; i++) {
    expect(strip(got[i]), `transitions of ${tenants[i].tenant} (partition ${i})\n${logs()}`).toEqual(strip(tenants[i].want));
    expect(await l.actionKeysOf(tenants[i].tenant), `actions of ${tenants[i].tenant}`).toEqual(RulesLane.actionKeys(tenants[i].want));
  }
}

const owned = async (e: NodeProcess): Promise<number[]> => (await stats(e).catch(() => null))?.assigned ?? [];

async function waitOwnership(engines: NodeProcess[], timeoutMs = 90_000): Promise<number[][]> {
  const until = Date.now() + timeoutMs;
  let parts: number[][] = [];
  while (Date.now() < until) {
    parts = await Promise.all(engines.map(owned));
    if (parts.every((p) => p.length > 0) && parts.flat().length === P && new Set(parts.flat()).size === P) return parts;
    await sleep(300);
  }
  throw new Error(`ownership not settled: ${JSON.stringify(parts)}`);
}

describe('partition-parallel rule engine (S7-F4, step 6c)', () => {
  it('[S7-F4.fence-cas] the claim CAS: a second claim bumps the generation; a write under the old claim is rolled back', async () => {
    const l = await RulesLane.create({ partitions: P });
    try {
      const store = new RuleStore(l.lane.tenantPool, l.topic);
      const a = await store.claim([0, 1], 'a', 'a#1');
      expect([...a.values()]).toEqual([1, 1]);
      const b = await store.claim([1], 'b', 'b#1');
      expect(b.get(1)).toBe(2);
      // a still holds 0, not 1: a write for both is fenced on 1 and NOTHING of it is committed
      await expect(store.persist([], [], [], undefined, undefined, new Map([[0, 7n], [1, 9n]]), new Map([[0, 'a#1'], [1, 'a#1']]))).rejects.toBeInstanceOf(FencedError);
      await store.persist([], [], [], undefined, undefined, new Map([[0, 7n], [1, 9n]]), new Map([[0, 'a#1'], [1, 'a#1']])).catch((e: FencedError) => expect(e.partitions).toEqual([1]));
      expect((await store.loadOffsets()).size).toBe(0);
      // b's write for 1 and a's for 0 go through
      await store.persist([], [], [], undefined, undefined, new Map([[1, 9n]]), new Map([[1, 'b#1']]));
      await store.persist([], [], [], undefined, undefined, new Map([[0, 7n]]), new Map([[0, 'a#1']]));
      expect(Object.fromEntries(await store.loadOffsets())).toEqual({ 0: '7', 1: '9' });
      // a partition never claimed on this database (a shard added later) is claimed by the first write
      await store.persist([], [], [], undefined, undefined, new Map([[5, 3n]]), new Map([[5, 'c#1']]));
      expect((await store.owners()).find((o) => o.partition === 5)).toMatchObject({ owner_id: 'c', generation: 1 });
    } finally {
      await l.cleanup();
    }
  });

  for (const n of [1, 3]) {
    it(`[S7-F4.golden-${n}] golden with ${n} engine(s) on 6 partitions: every transition and action exactly once`, async () => {
      const { l, tenants } = await sixTenantLane();
      try {
        const group = `golden${n}-${randomUUID().slice(0, 6)}`;
        const engines = Array.from({ length: n }, (_, i) => l.engine(group, envOf(tenants, { RULE_OWNER_ID: `${group}-${i}` })));
        if (n > 1) await waitOwnership(engines);
        await produce(l.topic, stream(tenants));
        await expectExactlyGolden(l, tenants, engines);
        if (n > 1) {
          const parts = await Promise.all(engines.map(owned));
          expect(parts.every((p) => p.length === 2)).toBe(true); // round robin: 6 partitions over 3 engines
        }
        for (const e of engines) expect(await metricValue(e, 'ep_rule_engine_fenced_writes_total')).toBe(0);
        await l.stopEngines();
      } finally {
        await l.cleanup();
      }
    });
  }

  it('[S7-F4.rebalance] 3 engines; one killed and one stopped mid-stream: no double fire, no missed fire', async () => {
    const { l, tenants } = await sixTenantLane();
    try {
      const group = `rebal-${randomUUID().slice(0, 6)}`;
      const engines = [0, 1, 2].map((i) => l.engine(group, envOf(tenants, { RULE_OWNER_ID: `${group}-${i}` })));
      await waitOwnership(engines);
      await produce(l.topic, stream(tenants, 0, 6));
      // part of the stream evaluated (every tenant's first FIRING is in windows 0-2)
      const until = Date.now() + 60_000;
      while (Date.now() < until && (await Promise.all(tenants.map((t) => l.transitionsOf(t.tenant)))).some((r) => r.length < 2)) await sleep(300);
      await engines[0].kill(); // SIGKILL: its partitions move after the session timeout (10 s here)
      engines[1].proc.kill('SIGTERM'); // leaves the group: its partitions move at once
      await produce(l.topic, stream(tenants, 6, WINDOWS));
      await expectExactlyGolden(l, tenants);
      expect((await owned(engines[2])).length).toBe(P);
      await l.stopEngines();
    } finally {
      await l.cleanup();
    }
  }, 300_000);

  it('[S7-F4.zombie] a paused owner\'s held write is fenced after its partitions moved; no duplicate', async () => {
    const { l, tenants } = await sixTenantLane();
    try {
      const group = `zombie-${randomUUID().slice(0, 6)}`;
      const a = l.engine(group, envOf(tenants, { RULE_OWNER_ID: `${group}-a`, DEBUG_FAULTS: 'true', LOG_ENABLED: 'true' }));
      const b = l.engine(group, envOf(tenants, { RULE_OWNER_ID: `${group}-b` }));
      const [aParts] = await waitOwnership([a, b]);
      const mine = tenants.filter((_, p) => aParts.includes(p));
      // a will compute the first transitions of its tenants and hold the write
      const hold = await fetch(a.url('/debug/hold'), { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ ms: 25_000 }) });
      expect(hold.status).toBe(200);
      await produce(l.topic, stream(tenants));
      const held = Date.now() + 30_000;
      while (Date.now() < held && !a.log.join('').includes('write held')) await sleep(100);
      expect(a.log.join(''), a.log.join('').slice(-2000)).toContain('write held');
      a.proc.kill('SIGSTOP'); // the zombie: paused in the middle of its tick, its claims still in memory
      // the group moves a's partitions to b (session timeout 10 s); b claims them, re-reads them and writes the golden
      const moved = Date.now() + 60_000;
      while (Date.now() < moved && (await owned(b)).length < P) await sleep(300);
      expect((await owned(b)).length).toBe(P);
      await expectExactlyGolden(l, tenants);
      a.proc.kill('SIGCONT'); // the held write runs now: fenced
      const fenced = Date.now() + 40_000;
      while (Date.now() < fenced && (await metricValue(a, 'ep_rule_engine_fenced_writes_total').catch(() => 0)) < 1) await sleep(300);
      expect(await metricValue(a, 'ep_rule_engine_fenced_writes_total')).toBeGreaterThanOrEqual(1);
      expect(a.log.join('')).toMatch(/fenced: partition\(s\)/);
      // the zombie wrote nothing: still exactly the golden (transitions and actions), mine included
      await expectExactlyGolden(l, tenants);
      expect(mine.length).toBeGreaterThan(0);
      // and the group settles again with both members
      await waitOwnership([a, b]);
      await l.stopEngines();
    } finally {
      await l.cleanup();
    }
  }, 300_000);
});
