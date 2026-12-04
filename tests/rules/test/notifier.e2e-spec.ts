// S5-F8 (steps 9b, 9c): the notifier end to end: actions.pending (Avro) -> notifier process -> webhook-sim, with
// Postgres action_log, the lane's own retry tiers (delays 300 / 600 / 1200 ms) and DLQ.
//
//   the PRD notifier matrix: success; transient then success (tier 1 then delivered); permanent -> DLQ with class;
//   timeout -> retry tiers then DLQ; circuit open (status:503) -> opens after 5, further actions deferred without
//   attempts, a half-open probe closes it once the sim answers ok; duplicate delivery -> one effective delivery
//   bulkhead: one tenant's endpoint hangs, 3 healthy tenants keep their latency, the hung endpoint never exceeds its cap
//   DLQ replay -> delivered once; replaying an already-delivered key -> skipped
//   the whole pipeline (rule engine -> outbox -> notifier -> sim): every actions row ends delivered, none pending
//   a restart at every notifier crash point: one effective delivery per key
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { CRASH_POINTS } from '@eventpulse/fault-injector';
import { metricValue } from '../../correctness/src/outbox.js';
import { sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { ABSENCE_RULE, RulesLane, THRESHOLD_RULE, golden, produce as produceAggregates, script } from '../src/harness.js';
import { NotifierLane, deadLetters } from '../src/notifier-harness.js';
import { metricSeries } from '../src/harness.js';

const pct = (xs: number[], p: number) => [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.ceil((p / 100) * xs.length) - 1)];

function dlqReplay(args: string[]): Promise<{ code: number | null; out: string }> {
  return new Promise((done) => {
    const p = spawn(process.execPath, ['src/cli.ts', ...args], { cwd: resolve(import.meta.dirname, '../../../tools/dlq-replay'), env: { ...process.env, DLQ_REPLAY_TEXTFILE: 'off', KAFKA_LOG_LEVEL: 'error' }, stdio: ['ignore', 'pipe', 'pipe'] });
    let out = '';
    p.stdout.on('data', (d) => (out += d));
    p.stderr.on('data', (d) => (out += d));
    p.once('exit', (code) => done({ code, out }));
  });
}

describe('notifier (S5-F8)', () => {
  let l: NotifierLane;

  beforeAll(async () => {
    l = await NotifierLane.create();
  }, 180_000);

  beforeEach(async () => {
    await l.freshTopics(); // see NotifierLane.freshTopics
  }, 60_000);

  afterAll(async () => {
    await l?.cleanup();
  });

  it('[G23.matrix] the PRD matrix: success; transient then success via tier 1; permanent -> DLQ with class; timeout -> tiers then DLQ; big response capped; duplicate -> one effective delivery', async () => {
    const ok = await l.endpoint('/ok');
    const flaky = await l.endpoint('/flaky');
    const bad = await l.endpoint('/bad');
    const hang = await l.endpoint('/hang', { timeout_ms: 300 });
    const big = await l.endpoint('/big');
    l.sim.setMode('fail-n:1', '/flaky');
    l.sim.setMode('status:400', '/bad');
    l.sim.setMode('hang', '/hang');
    l.sim.setMode('big:5000000', '/big');
    const a = { ok: l.action(ok), flaky: l.action(flaky), bad: l.action(bad), hang: l.action(hang), big: l.action(big) };
    await l.produce([...Object.values(a), a.ok]); // a.ok twice: the same message produced again
    const n = l.notifier(`notifier-e2e-${randomUUID().slice(0, 6)}`);
    const log = await l.waitFinal(Object.values(a).map((x) => x.idempotency_key), 90_000);

    expect(log.get(a.ok.idempotency_key)).toMatchObject({ status: 'delivered', attempts: 1, last_status_code: 200 });
    expect(log.get(a.flaky.idempotency_key)).toMatchObject({ status: 'delivered', attempts: 2 }); // main fails, tier 1 delivers
    expect(log.get(a.bad.idempotency_key)).toMatchObject({ status: 'dlq', attempts: 1, last_status_code: 400, last_error: 'PERMANENT_DELIVERY:http_400' });
    expect(log.get(a.hang.idempotency_key)).toMatchObject({ status: 'dlq', attempts: 4, last_error: 'TRANSIENT_DELIVERY:timeout_exhausted' }); // main + 3 tiers
    expect(log.get(a.big.idempotency_key)).toMatchObject({ status: 'delivered', last_status_code: 200 });
    expect(l.sim.received('/flaky').map((d) => [d.attempt, d.answered])).toEqual([[1, 500], [2, 200]]);
    expect(l.sim.received('/bad')).toHaveLength(1); // permanent: no retry

    const dl = await deadLetters(l);
    expect(dl.map((d) => [d.error_class, d.error_code, d.attempts]).sort()).toEqual([['PERMANENT_DELIVERY', 'http_400', 0], ['TRANSIENT_DELIVERY', 'timeout_exhausted', 3]]);
    expect(dl.every((d) => d.source_topic === l.topic)).toBe(true); // where it was FIRST consumed, kept across tiers
    expect(dl.find((d) => d.error_code === 'timeout_exhausted')!.failed_topic).toBe(l.retryTopics[2]);

    await sleep(1_000); // the duplicated message of a.ok is processed after its first copy
    expect(l.sim.stats('/ok')).toMatchObject({ deliveries: 1, effective: 1, duplicates: 0 });
    expect(await metricValue(n, 'ep_notifier_duplicates_suppressed_total')).toBeGreaterThanOrEqual(1);
    expect(await metricSeries(n, 'ep_notifier_retry_total', 'tier="1"')).toBeGreaterThanOrEqual(2); // flaky + hang
    expect(await metricSeries(n, 'ep_notifier_dlq_total', 'reason="http_400"')).toBe(1);
    await l.stop();
  }, 180_000);

  it('[G23.disabled] an endpoint disabled through the admin API: its actions go to the DLQ without a request (config.changed invalidates the cache)', async () => {
    const ep = await l.endpoint('/off');
    l.notifier(`notifier-e2e-${randomUUID().slice(0, 6)}`);
    const first = l.action(ep);
    await l.produce([first]);
    await l.waitFinal([first.idempotency_key]);
    expect((await l.rules.call('PUT', `/endpoints/${ep}`, { url: l.sim.url('/off'), enabled: false })).status).toBe(200);
    const until = Date.now() + 20_000;
    let result = '';
    while (Date.now() < until && result !== 'dlq') {
      const a = l.action(ep);
      await l.produce([a]);
      result = (await l.waitFinal([a.idempotency_key])).get(a.idempotency_key)!.status;
    }
    expect(result).toBe('dlq');
    await l.stop();
  }, 120_000);

  it('[G23.breaker] circuit breaker: 503 endpoint -> opens after 5; further actions deferred WITHOUT attempts; once the sim is ok a half-open probe closes it and everything is delivered', async () => {
    const ep = await l.endpoint('/down', { max_concurrency: 4 });
    l.sim.setMode('status:503', '/down');
    const actions = Array.from({ length: 12 }, () => l.action(ep));
    await l.produce(actions);
    // 5 s open: long enough that the sim is switched to ok before the first half-open probe (a probe that meets the
    // 503 is a real attempt, and enough of them would exhaust an action's tiers)
    const n = l.notifier(`notifier-e2e-${randomUUID().slice(0, 6)}`, { BREAKER_OPEN_MS: '5000', BREAKER_ERROR_RATE: '0' });
    const until = Date.now() + 30_000;
    let health: any = null;
    while (Date.now() < until) {
      health = (await l.rules.call('GET', `/endpoints/${ep}/health`)).body;
      if (health?.breaker?.state === 'open') break;
      await sleep(100);
    }
    expect(health.breaker.state).toBe('open');
    // the actions still waiting come due on their tiers and meet the open breaker
    const by = Date.now() + 10_000;
    while (Date.now() < by && (await metricSeries(n, 'ep_notifier_deferred_total', 'reason="breaker"')) === 0) await sleep(100);
    expect(await metricSeries(n, 'ep_notifier_deferred_total', 'reason="breaker"')).toBeGreaterThan(0);
    const attemptsWhileOpen = l.sim.stats('/down').deliveries;
    expect(attemptsWhileOpen).toBe(5); // 5 failures opened it; nothing else reached the endpoint
    const logs = await l.log(actions.map((a) => a.idempotency_key));
    expect([...logs.values()].reduce((s, r) => s + r.attempts, 0)).toBe(5); // deferrals are not attempts

    l.sim.setMode('ok', '/down');
    const all = await l.waitFinal(actions.map((a) => a.idempotency_key), 60_000);
    // Delivered after recovery, or (rarely) dead-lettered BEFORE the breaker opened: one action can use its 4 attempts
    // (main + 3 tiers) while the endpoint is still short of 5 failures in a row. Never anything else.
    const dlq = [...all.values()].filter((r) => r.status !== 'delivered');
    expect(dlq.every((r) => r.status === 'dlq' && r.attempts === 4 && r.last_error === 'TRANSIENT_DELIVERY:http_503_exhausted'), JSON.stringify(dlq)).toBe(true);
    expect(dlq.length).toBeLessThanOrEqual(1);
    expect((await l.rules.call('GET', `/endpoints/${ep}/health`)).body.breaker.state).toBe('closed');
    expect(await metricSeries(n, 'ep_notifier_breaker_transitions_total', 'to="closed"')).toBeGreaterThanOrEqual(1);
    expect(l.sim.stats('/down').effective).toBe(12 - dlq.length);
    await l.stop();
  }, 120_000);

  it('[G25.notifier-bulkhead] bulkhead: one tenant\'s endpoint hangs; 3 healthy tenants keep their delivery latency (p99 within 2x baseline); the hung endpoint never exceeds its cap', async () => {
    const healthy: string[] = [];
    const healthyTenants: string[] = [];
    for (let i = 0; i < 3; i++) {
      healthyTenants.push(await l.tenantNamed(`bh${i}`));
      healthy.push(await l.endpoint(`/healthy-${i}`, { max_concurrency: 8 }, healthyTenants[i]));
      // room above the 4 actions per round, so no healthy action is ever deferred by its OWN cap (that would add a
      // 0.5-1 s deferral and measure the cap, not the hung neighbor)
      const lim = { rate_per_s: 100, burst: 200, max_payload_bytes: 65_536, max_inflight: 64, action_rate_per_min: 600, action_concurrency: 16, max_rules: 100 };
      expect((await l.rules.call('PUT', '/limits', lim, healthyTenants[i])).status).toBe(200);
    }
    const hungTenant = await l.tenantNamed('hung');
    const hung = await l.endpoint('/hung', { timeout_ms: 2_000, max_concurrency: 2 }, hungTenant);
    l.sim.setMode('hang', '/hung');
    const latencies = (paths: string[], since: number) => l.sim.received().filter((d) => paths.includes(d.path) && Date.parse(d.at) >= since && d.answered === 200).map((d) => Date.parse(d.at) - Date.parse((d.body as any).created_at));
    const paths = healthy.map((_, i) => `/healthy-${i}`);
    const n = l.notifier(`notifier-e2e-${randomUUID().slice(0, 6)}`);
    // warm-up (discarded): the first round waits for the consumer group to join
    const warm = healthy.flatMap((e, i) => Array.from({ length: 4 }, () => ({ ...l.action(e), tenant_id: healthyTenants[i] })));
    await l.produce(warm);
    await l.waitFinal(warm.map((a) => a.idempotency_key));
    // baseline: healthy tenants only, a few rounds
    const t0 = Date.now();
    for (let round = 0; round < 10; round++) {
      const batch = healthy.flatMap((e, i) => Array.from({ length: 4 }, () => ({ ...l.action(e), tenant_id: healthyTenants[i] })));
      await l.produce(batch);
      await l.waitFinal(batch.map((a) => a.idempotency_key));
    }
    const base = latencies(paths, t0);
    // with the hung tenant flooding its endpoint at the same time
    await l.produce(Array.from({ length: 40 }, () => ({ ...l.action(hung), tenant_id: hungTenant })));
    const t1 = Date.now();
    for (let round = 0; round < 10; round++) {
      const batch = healthy.flatMap((e, i) => Array.from({ length: 4 }, () => ({ ...l.action(e), tenant_id: healthyTenants[i] })));
      await l.produce(batch);
      await l.waitFinal(batch.map((a) => a.idempotency_key));
    }
    const during = latencies(paths, t1);
    const report = { baseline_p99_ms: pct(base, 99), during_p99_ms: pct(during, 99), hung_max_inflight: l.sim.stats('/hung').maxConcurrent };
    console.log(JSON.stringify(report));
    expect(base.length).toBe(120);
    expect(during.length).toBe(120);
    expect(report.hung_max_inflight).toBeLessThanOrEqual(2);
    expect(await metricSeries(n, 'ep_notifier_deferred_total', 'reason="tenant_cap"')).toBe(0); // healthy: never capped
    expect(await metricSeries(n, 'ep_notifier_deferred_total', 'reason="endpoint_cap"')).toBeGreaterThan(0); // the hung one
    // 2x baseline, with a 150 ms floor: on this host a 120-sample p99 varies 80-300 ms run to run at baseline alone
    // (Kafka fetch / produce timing). A broken bulkhead costs the healthy tenants SECONDS (the hung timeout is 2 s).
    expect(report.during_p99_ms).toBeLessThanOrEqual(Math.max(2 * report.baseline_p99_ms, report.baseline_p99_ms + 150));
    await l.stop();
  }, 180_000);

  it('[G23.dlq-replay] DLQ replay (dlq-replay --source-topic): a fixed endpoint gets the action once; replaying an already-delivered key is skipped', async () => {
    const ep = await l.endpoint('/replay');
    l.sim.setMode('status:400', '/replay');
    const a = l.action(ep);
    await l.produce([a]);
    const group = `notifier-e2e-${randomUUID().slice(0, 6)}`;
    l.notifier(group);
    expect((await l.waitFinal([a.idempotency_key])).get(a.idempotency_key)!.status).toBe('dlq');
    l.sim.setMode('ok', '/replay'); // "the manual fix"
    const env = ['--source-topic', l.dlqTopic, '--tenant', l.tenant, '--execute', '--yes', '--json'];
    const r1 = await dlqReplay(['replay', ...env, '--error-code', 'http_400']);
    expect(r1.code, r1.out).toBe(0);
    const until = Date.now() + 30_000;
    while (Date.now() < until && (await l.log([a.idempotency_key])).get(a.idempotency_key)?.status !== 'delivered') await sleep(200);
    expect((await l.log([a.idempotency_key])).get(a.idempotency_key)!.status).toBe('delivered');
    expect(l.sim.stats('/replay')).toMatchObject({ effective: 1 });
    // the same dead letter again: re-injected, and the notifier skips the delivered key
    const r2 = await dlqReplay(['replay', ...env, '--error-code', 'http_400', '--include-replayed']);
    expect(r2.code, r2.out).toBe(0);
    await sleep(3_000);
    expect(l.sim.stats('/replay')).toMatchObject({ deliveries: 2, effective: 1 }); // the 400 and the one success
    await l.stop();
  }, 120_000);

  it('[G23.pipeline] the whole pipeline: rule engine -> outbox -> notifier -> receiver; every actions row ends delivered, none left pending', async () => {
    const rules = l.rules;
    expect((await rules.call('PUT', `/endpoints/${rules.endpointId}`, { url: l.sim.url('/pipeline') })).status).toBe(200);
    await rules.addRule(THRESHOLD_RULE(rules.endpointId));
    await rules.addRule(ABSENCE_RULE(rules.endpointId));
    const want = RulesLane.actionKeys(golden(rules.rules));
    await produceAggregates(rules.topic, script(rules.tenant));
    rules.engine(`pipe-${randomUUID().slice(0, 6)}`);
    l.notifier(`notifier-pipe-${randomUUID().slice(0, 6)}`, { ACTIONS_TOPIC: rules.actionsTopic });
    const until = Date.now() + 90_000;
    let rows: { idempotency_key: string; status: string }[] = [];
    while (Date.now() < until) {
      rows = await rules.actions();
      if (rows.length === want.length && rows.every((x) => x.status !== 'pending')) break;
      await sleep(300);
    }
    expect(rows.map((x) => x.idempotency_key)).toEqual(want);
    expect(rows.every((x) => x.status === 'delivered')).toBe(true);
    expect(l.sim.stats('/pipeline')).toMatchObject({ effective: want.length, duplicates: 0 });
    await rules.stopEngines();
    await l.stop();
  }, 180_000);

  for (const point of CRASH_POINTS.filter((p) => p.component === 'notifier')) {
    it(`[G23.restart] restart after a crash at ${point.name}: every action delivered, one effective delivery per key`, async () => {
      const path = `/crash-${point.name.split(':')[1]}`;
      const ep = await l.endpoint(path);
      const actions = Array.from({ length: 20 }, () => l.action(ep));
      await l.produce(actions);
      const group = `notifier-crash-${randomUUID().slice(0, 6)}`;
      const crashing = l.notifier(group, { DEBUG_FAULTS: 'true', FAULTS: `${point.name}@5` });
      const exit = await Promise.race([crashing.exited, sleep(60_000).then(() => null)]);
      expect(exit?.signal, crashing.log.join('').slice(-2000)).toBe('SIGKILL');
      expect(crashing.log.join('')).toContain(`CRASH_AT=${point.name}`);
      const restarted = l.notifier(group, { LOG_ENABLED: 'true' });
      // the restarted consumers (main + 3 tiers) join only after the dead member's Kafka session expires (~45 s)
      const log = await l.waitFinal(actions.map((a) => a.idempotency_key), 180_000).catch(async (e) => {
        throw new Error(`${(e as Error).message.slice(0, 300)}\nstats ${JSON.stringify(await restarted.json('/debug/stats').catch(() => null))}\nlog ${restarted.log.join('').slice(-4000)}`);
      });
      expect([...log.values()].every((r) => r.status === 'delivered')).toBe(true);
      const s = l.sim.stats(path);
      // One effective delivery per key. Duplicates at the receiver are possible at BOTH points: actions run
      // concurrently, so a crash can also kill deliveries that answered 2xx and were not marked yet.
      expect(s.effective).toBe(20);
      const perKey = new Map<string, number>();
      for (const d of l.sim.received(path)) if (d.answered === 200) perKey.set(d.idempotencyKey!, (perKey.get(d.idempotencyKey!) ?? 0) + 1);
      expect(perKey.size).toBe(20);
      await l.stop();
    }, 300_000);
  }
});
