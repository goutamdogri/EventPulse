// Step 10.5 unit tests: the seed is idempotent; scenario timelines (phase order, durations, load plan matches the
// phases); the runner (dry run calls nothing, markers per phase, every fault undone, also on abort and error).
import type { Actions } from './runner.ts';
import { CleanupStack, runScenario, timeline } from './runner.ts';
import { CHAOS_KINDS, SCENARIOS, SHORT_S, buildScenario, totalSeconds } from './scenarios.ts';
import type { AdminClient } from './seed.ts';
import { demoTenants, formatKeys, parseKeys, seed } from './seed.ts';

function fakeAdmin() {
  const tenants = new Set<string>();
  const endpoints = new Map<string, { endpoint_id: string; url: string }[]>();
  const rules = new Map<string, { rule_id: string; name: string }[]>();
  const calls: string[] = [];
  let n = 0;
  const admin: AdminClient = {
    async call(method, path, body: any) {
      calls.push(`${method} ${path}`);
      const m = /^\/v1\/admin\/tenants(?:\/([^/]+)\/(limits|api-keys|endpoints|rules)(?:\/(.+))?)?$/.exec(path)!;
      const [, t, what, id] = m;
      if (!t) {
        tenants.add(body.tenant_id);
        return { status: 201, body: {} };
      }
      if (what === 'limits') return { status: 200, body: {} };
      if (what === 'api-keys') return { status: 201, body: { api_key: `key-${++n}` } };
      if (what === 'endpoints') {
        const l = endpoints.get(t) ?? [];
        endpoints.set(t, l);
        if (method === 'GET') return { status: 200, body: { endpoints: l } };
        l.push({ endpoint_id: `ep_${++n}`, url: body.url });
        return { status: 201, body: l.at(-1) };
      }
      const l = rules.get(t) ?? [];
      rules.set(t, l);
      if (method === 'GET') return { status: 200, body: { rules: l } };
      if (method === 'POST') l.push({ rule_id: `r_${++n}`, name: body.name });
      if (method === 'PUT' && !l.some((r) => r.rule_id === id)) return { status: 404, body: {} };
      return { status: 200, body: {} };
    },
  };
  return { admin, tenants, endpoints, rules, calls };
}

describe('seed (10.1)', () => {
  it('creates tenants, limits, one key each, one endpoint and two rules per demo tenant', async () => {
    const f = fakeAdmin();
    const r = await seed(f.admin, {});
    expect([...f.tenants].sort()).toEqual(['demo-acme', 'demo-globex', 'demo-noisy', 'synthetic-0', 'synthetic-1', 'synthetic-2']);
    expect(Object.keys(r.keys)).toHaveLength(6);
    expect(r.created.endpoints).toEqual(['demo-acme', 'demo-globex', 'demo-noisy']);
    expect(r.created.rules).toHaveLength(6);
    expect(f.endpoints.has('synthetic-0')).toBe(false);
  });

  it('is idempotent: a second run keeps the keys, reuses the endpoint, updates the rules', async () => {
    const f = fakeAdmin();
    const first = await seed(f.admin, {});
    const second = await seed(f.admin, first.keys);
    expect(second.keys).toEqual(first.keys);
    expect(second.created).toEqual({ keys: [], endpoints: [], rules: [] });
    expect(second.updated.rules).toHaveLength(6);
    expect([...f.endpoints.values()].every((l) => l.length === 1)).toBe(true);
    expect([...f.rules.values()].every((l) => l.length === 2)).toBe(true);
    expect((await seed(f.admin, first.keys, { newKeys: true })).created.keys).toHaveLength(6);
  });

  it('limits: acme takes a 100x spike unthrottled, noisy is limited low; keys file round trip', () => {
    const [acme, , noisy] = demoTenants();
    expect(acme!.limits.rate_per_s).toBeGreaterThanOrEqual(acme!.steadyRate * 100);
    expect(noisy!.limits.rate_per_s).toBe(50);
    const keys = { 'demo-acme': 'k1', 'synthetic-0': 'k2' };
    expect(parseKeys(formatKeys(keys))).toEqual(keys);
    expect(formatKeys(keys)).toContain('KEY_DEMO_ACME=k1');
  });
});

describe('scenarios (10.3)', () => {
  it('every scenario has phases in order; the load plan matches the phase boundaries', () => {
    const full = buildScenario('full');
    expect(full.phases.map((p) => p.name)).toEqual(['steady', 'spike', 'cool-down', 'noisy', 'fault:broker', 'recovery']);
    expect(full.load.spike!.atS).toBe(60);
    expect(full.load.noisy!.atS).toBe(150);
    expect(totalSeconds(full)).toBe(360);
    const spike = buildScenario('spike');
    expect(spike.load.spike).toEqual({ tenant: 'demo-acme', x: 100, atS: 60, forS: 60 });
    expect(buildScenario('noisy').load.noisy).toEqual({ tenant: 'demo-noisy', rate: 1000, atS: 30, forS: 120 });
    expect(buildScenario('steady', { durationS: 90 }).phases[0]!.seconds).toBe(90);
  });

  it('short (smoke): every phase SHORT_S, spike and noisy windows inside the run', () => {
    for (const n of SCENARIOS) {
      const sc = buildScenario(n, { short: true });
      expect(sc.phases.every((p) => p.seconds === SHORT_S)).toBe(true);
      for (const w of [sc.load.spike, sc.load.noisy]) if (w) expect(w.atS + w.forS).toBeLessThanOrEqual(totalSeconds(sc));
    }
  });

  it('chaos and full are audited; each chaos kind faults in one phase and undoes it in the next', () => {
    expect(SCENARIOS.filter((n) => buildScenario(n).audit)).toEqual(['chaos', 'full']);
    for (const c of CHAOS_KINDS) {
      const sc = buildScenario('chaos', { chaos: c });
      expect(sc.phases.map((p) => p.name)).toEqual(['steady', `fault:${c}`, 'recover']);
      expect(sc.phases[1]!.enter).toBeTypeOf('function');
      expect(sc.phases[2]!.enter).toBeTypeOf('function');
    }
    expect(timeline(buildScenario('chaos')).at(-1)).toMatch(/audit/);
  });
});

function fakeActions(o: { failOn?: string; abortAt?: string } = {}) {
  const calls: string[] = [];
  const ctl = new AbortController();
  const rec = (name: string) => async (...args: unknown[]) => {
    calls.push(`${name}${args.length && typeof args[0] === 'string' ? ` ${args[0]}` : ''}`);
    if (o.failOn === name) throw new Error(`${name} failed`);
  };
  const a: Actions = {
    startLoad: rec('startLoad'), stopLoad: rec('stopLoad'), startFlood: rec('startFlood'), stopFlood: rec('stopFlood'),
    marker: async (_s, phase) => {
      calls.push(`marker ${phase}`);
      if (o.abortAt === phase) ctl.abort();
    },
    dockerStop: rec('dockerStop'), dockerStart: rec('dockerStart'), killService: rec('killService'), startService: rec('startService'),
    toxicAdd: rec('toxicAdd'), toxicRemove: rec('toxicRemove'),
    auditStart: rec('auditStart'),
    auditEnd: async () => (calls.push('auditEnd'), 0),
    health: async () => (calls.push('health'), []),
    sleep: (_ms, signal) => (signal.aborted ? Promise.reject(new Error('aborted')) : Promise.resolve()),
    log: () => {},
  };
  return { a, calls, signal: ctl.signal };
}

describe('runner (10.3)', () => {
  it('dry run prints the timeline and calls nothing', async () => {
    const f = fakeActions();
    const r = await runScenario(buildScenario('full'), f.a, { dryRun: true, runId: 'abcdef01' });
    expect(f.calls).toEqual([]);
    expect(r.phases).toEqual([]);
  });

  it('chaos: audit start, load, a marker per phase, fault then undo, audit end, health', async () => {
    const f = fakeActions();
    const r = await runScenario(buildScenario('chaos', { chaos: 'processor' }), f.a, { runId: 'abcdef01', checkHealth: true });
    expect(f.calls).toEqual([
      'auditStart abcdef01', 'startLoad', 'marker steady', 'marker fault:processor', 'killService processor',
      'marker recover', 'startService processor', 'stopLoad', 'auditEnd', 'health',
    ]);
    expect(r).toMatchObject({ aborted: false, audit: 0, problems: [] });
  });

  it('Ctrl-C during the fault: the fault and the load are undone (newest first), no audit', async () => {
    const f = fakeActions({ abortAt: 'fault:broker' });
    const r = await runScenario(buildScenario('chaos', { chaos: 'broker' }), f.a, { runId: 'abcdef01', signal: f.signal });
    expect(r.aborted).toBe(true);
    expect(f.calls.slice(-3)).toEqual(['dockerStop ep-kafka2', 'dockerStart ep-kafka2', 'stopLoad']);
    expect(f.calls).not.toContain('auditEnd');
  });

  it('an error in a phase still undoes everything in place, then is thrown', async () => {
    const f = fakeActions({ failOn: 'startService' });
    await expect(runScenario(buildScenario('chaos', { chaos: 'gateway' }), f.a, { runId: 'abcdef01' })).rejects.toThrow('startService failed');
    // the scenario's own undo failed, so the cleanup tries it again, then stops the load
    expect(f.calls.slice(-3)).toEqual(['startService realtime-gateway-1', 'startService realtime-gateway-1', 'stopLoad']);
  });

  it('CleanupStack: settle removes the newest of a key; run continues past a failing undo', async () => {
    const s = new CleanupStack();
    const done: string[] = [];
    s.push('a', async () => void done.push('a'));
    s.push('b', async () => {
      throw new Error('x');
    });
    s.push('c', async () => void done.push('c'));
    s.settle('c');
    await s.run(() => {});
    expect(done).toEqual(['a']);
    expect(s.keys).toEqual([]);
  });
});
