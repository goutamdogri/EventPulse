// S5-F7 (step 8b): the rule engine end to end, on a scripted aggregates.out stream (src/harness.ts):
//
//   12 one-minute windows of order.failed (two src partitions, early + final versions) and heartbeat (windows 0-5
//   only), __probe records on every partition keeping the watermark moving; two rules:
//     orders failing    count > 100, clear 80, for 2 windows           -> FIRING / RESOLVED twice
//     heartbeat missing absent, for 2 windows                          -> FIRING at window 7 (nothing arrives)
//
// 1. golden: the transitions written equal what packages/rules computes window by window; a late update of an
//    evaluated window is counted, not re-evaluated
// 2. replay: offsets reset, the same stream read again -> zero new rows, suppressed{duplicate} > 0
// 3. restart at every rule-engine crash point -> the transitions equal the uninterrupted run
// 4. reload: disabling the FIRING absence rule through the admin API -> exactly one RESOLVED (rule_disabled)
// S5-F8 (9a): every FIRING / RESOLVED makes exactly one action row + one outbox row, in the transition's transaction
// (at every crash point: actions always match the committed transitions); a replay adds none; an action rate of
// 1/min suppresses the rest and sends one storm summary per minute.
import { randomUUID } from 'node:crypto';
import { Redis } from 'ioredis';
import { CRASH_POINTS } from '@eventpulse/fault-injector';
import { metricValue } from '../../correctness/src/outbox.js';
import { sleep, withAdmin } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { ABSENCE_RULE, LAST_END, RulesLane, THRESHOLD_RULE, golden, lateTail, metricSeries, produce, script, stats, twoShardCrashRun } from '../src/harness.js';
import type { Row } from '../src/harness.js';

const strip = (rs: Row[]) => rs.map(({ reason: _r, ...x }) => x);

describe('rule engine (S5-F7)', () => {
  let l: RulesLane;
  let want: Row[];
  let thresholdId: string;
  let absenceId: string;

  beforeAll(async () => {
    l = await RulesLane.create();
    thresholdId = await l.addRule(THRESHOLD_RULE(l.endpointId));
    absenceId = await l.addRule(ABSENCE_RULE(l.endpointId));
    want = golden(l.rules);
    await produce(l.topic, script(l.tenant));
  }, 120_000);

  afterAll(async () => {
    await l?.cleanup();
  });

  it('[G22.golden] golden: the transitions written equal the state machine run window by window; a late update is not re-evaluated', async () => {
    const of = (id: string) => want.filter((r) => r.rule_id === id).map((r) => r.transition);
    expect(of(thresholdId)).toEqual(['PENDING', 'FIRING', 'RESOLVED', 'PENDING', 'FIRING', 'RESOLVED', 'PENDING', 'PENDING_CANCELLED']);
    expect(of(absenceId)).toEqual(['PENDING', 'FIRING']);
    const engine = l.engine(`golden-${randomUUID().slice(0, 6)}`);
    const got = await l.waitTransitions(want);
    expect(strip(got)).toEqual(strip(want));
    // 9a: one action per FIRING / RESOLVED, enqueued through the outbox, published by the relay
    const actions = await l.actions();
    expect(actions.map((a) => a.idempotency_key)).toEqual(RulesLane.actionKeys(want));
    expect(actions.every((a) => a.status === 'pending' && a.kind === 'alert')).toBe(true);
    expect(actions.find((a) => a.transition === 'FIRING' && a.rule_id === absenceId)?.payload).toMatchObject({ endpoint_id: l.endpointId, severity: 'warning', seq: 2, tenant_id: l.tenant });
    expect(await l.actionOutboxRows()).toBe(actions.length);
    const until0 = Date.now() + 20_000;
    let published = 0;
    while (Date.now() < until0 && published < actions.length) {
      published = (await withAdmin((a) => a.fetchTopicOffsets(l.actionsTopic))).reduce((s: number, p: any) => s + Number(p.high), 0);
      if (published < actions.length) await sleep(200);
    }
    expect(published).toBe(actions.length);
    expect(await l.states()).toEqual({ [thresholdId]: 'OK', [absenceId]: 'FIRING' });

    await produce(l.topic, lateTail(l.tenant));
    const until = Date.now() + 20_000;
    while (Date.now() < until && (await metricValue(engine, 'ep_rule_late_updates_total')) < 1) await sleep(200);
    expect(await metricValue(engine, 'ep_rule_late_updates_total')).toBeGreaterThanOrEqual(1);
    expect(strip(await l.transitions())).toEqual(strip(want));
    const s = await stats(engine);
    expect(s.assigned.length).toBeGreaterThan(0);
    expect(s.eval_watermark_ms).toBeGreaterThanOrEqual(LAST_END);
    const metrics = await (await fetch(engine.url('/metrics'))).text();
    expect(metrics).toMatch(/ep_rule_evaluation_lag_seconds_count\{basis="watermark"\} [1-9]/);
    expect(metrics).toMatch(/ep_rule_evaluation_lag_seconds_count\{basis="window_end"\} [1-9]/);
    await l.stopEngines();
  }, 120_000);

  it('admin API: current alert states from the engine\'s Redis mirror, Postgres when the mirror misses; history', { timeout: 120_000 }, async () => {
    const a = await l.call('GET', '/alerts');
    expect(a.status).toBe(200);
    const by = Object.fromEntries(a.body.alerts.map((x: any) => [x.rule_id, x]));
    expect(by[absenceId]).toMatchObject({ state: 'FIRING', source: 'redis', name: 'heartbeat missing', transition_seq: 2 });
    expect(by[absenceId].alert_id).toMatch(new RegExp(`^${absenceId}:`));
    expect(by[thresholdId]).toMatchObject({ state: 'OK', source: 'redis' });
    expect(a.body.counts).toMatchObject({ FIRING: 1, OK: 1 });
    expect((await l.call('GET', '/alerts?state=FIRING')).body.alerts.map((x: any) => x.rule_id)).toEqual([absenceId]);
    expect((await l.call('GET', '/alerts?state=SOMETIMES')).status).toBe(400);

    // the mirror is ephemeral: without it the same answer comes from Postgres
    const redis = new Redis(process.env.TEST_REDIS_URL ?? 'redis://localhost:6379/15');
    try {
      await redis.del(`alert:{${l.tenant}}:${absenceId}`);
    } finally {
      redis.disconnect();
    }
    const b = await l.call('GET', '/alerts');
    expect(b.body.alerts.find((x: any) => x.rule_id === absenceId)).toMatchObject({ state: 'FIRING', source: 'postgres', transition_seq: 2 });

    // ... and the engine puts the mirror back (start, then every RULE_MIRROR_REFRESH_MS)
    const engine = l.engine(`mirror-${randomUUID().slice(0, 6)}`, { RULE_MIRROR_REFRESH_MS: '300' });
    const until = Date.now() + 30_000;
    let src = '';
    while (Date.now() < until && src !== 'redis') {
      src = (await l.call('GET', '/alerts')).body.alerts.find((x: any) => x.rule_id === absenceId)?.source;
      if (src !== 'redis') await sleep(200);
    }
    expect(src).toBe('redis');
    // deleted while the engine runs: back within a refresh, with no state change needed
    const r2 = new Redis(process.env.TEST_REDIS_URL ?? 'redis://localhost:6379/15');
    try {
      await r2.del(`alert:{${l.tenant}}:${absenceId}`);
      const back = Date.now() + 10_000;
      while (Date.now() < back && (await r2.exists(`alert:{${l.tenant}}:${absenceId}`)) === 0) await sleep(100);
      expect(await r2.hget(`alert:{${l.tenant}}:${absenceId}`, 'state')).toBe('FIRING');
    } finally {
      r2.disconnect();
    }
    expect(await metricValue(engine, 'ep_rule_redis_mirror_refreshes_total')).toBeGreaterThanOrEqual(2);
    await l.stopEngines();

    const h = await l.call('GET', `/alerts/history?rule_id=${thresholdId}&limit=3`);
    expect(h.status).toBe(200);
    expect(h.body.transitions.map((t: any) => t.transition)).toEqual(['PENDING_CANCELLED', 'PENDING', 'RESOLVED']); // newest first
    expect((await l.call('GET', '/alerts/history')).body.transitions).toHaveLength(want.length);
    expect((await l.call('GET', '/alerts/history?limit=0')).status).toBe(400);
  });

  it('[G22.replay] replay: offsets reset, the whole stream read again -> zero new transitions, duplicates counted', async () => {
    const before = await l.transitions();
    await l.resetOffsets();
    const engine = l.engine(`replay-${randomUUID().slice(0, 6)}`);
    const until = Date.now() + 60_000;
    while (Date.now() < until) {
      const s = await stats(engine).catch(() => null);
      if (s?.eval_watermark_ms >= LAST_END + 60_000 && s.open_windows === 0) break;
      await sleep(300);
    }
    const actionsBefore = await l.actions();
    await sleep(1_000);
    expect(await l.transitions()).toEqual(before);
    expect(await l.actions()).toEqual(actionsBefore); // no extra action
    expect(await l.actionOutboxRows()).toBe(actionsBefore.length);
    expect(await metricSeries(engine, 'ep_rule_suppressed_total', 'reason="duplicate"')).toBeGreaterThan(0);
    expect(await metricValue(engine, 'ep_rule_transitions_total')).toBe(0);
    await l.stopEngines();
  }, 120_000);

  // rule-engine:between-shard-commits needs a tick that writes to two shards: its own test below
  for (const point of CRASH_POINTS.filter((p) => p.component === 'rule-engine' && p.name !== 'rule-engine:between-shard-commits')) {
    it(`[G22.restart] restart after a crash at ${point.name}: the transitions equal the uninterrupted run`, async () => {
      await l.resetEngineState();
      const lock = `crash-${randomUUID().slice(0, 6)}`;
      const crashing = l.engine(lock, { DEBUG_FAULTS: 'true', FAULTS: `${point.name}@2` });
      const exit = await Promise.race([crashing.exited, sleep(60_000).then(() => null)]);
      expect(exit?.signal, crashing.log.join('').slice(-2000)).toBe('SIGKILL');
      expect(crashing.log.join('')).toContain(`CRASH_AT=${point.name}`);
      const committed = await l.transitions();
      const atCrash = committed.length;
      // the transaction is all or nothing: the actions at crash time are exactly those of the committed transitions
      expect((await l.actions()).map((a) => a.idempotency_key)).toEqual(RulesLane.actionKeys(committed));
      expect(await l.actionOutboxRows()).toBe(RulesLane.actionKeys(committed).length);
      l.engine(lock);
      const got = await l.waitTransitions(want);
      expect(strip(got)).toEqual(strip(want));
      expect((await l.actions()).map((a) => a.idempotency_key)).toEqual(RulesLane.actionKeys(want)); // exactly one each
      expect(await l.actionOutboxRows()).toBe(RulesLane.actionKeys(want).length);
      expect(atCrash).toBeLessThan(want.length); // it really died mid-stream
      await l.stopEngines();
    }, 120_000);
  }

  it('[G22.reload] reload: disabling the FIRING absence rule through the admin API resolves it once (rule_disabled)', async () => {
    const engine = l.engine(`reload-${randomUUID().slice(0, 6)}`);
    await l.waitTransitions(want);
    const ready = Date.now() + 30_000; // config.changed consumer assigned: changes from now on are seen
    while (Date.now() < ready && !(await stats(engine).catch(() => null))?.config_ready) await sleep(200);
    expect((await l.states())[absenceId]).toBe('FIRING');
    const r = await l.call('PATCH', `/rules/${absenceId}`, { enabled: false });
    expect(r.status).toBe(200);
    const until = Date.now() + 20_000;
    let resolved: Row[] = [];
    while (Date.now() < until) {
      resolved = (await l.transitions()).filter((t) => t.rule_id === absenceId && t.transition === 'RESOLVED');
      if (resolved.length > 0) break;
      await sleep(200);
    }
    await sleep(1_000);
    resolved = (await l.transitions()).filter((t) => t.rule_id === absenceId && t.transition === 'RESOLVED');
    const why = async () => `stats ${JSON.stringify(await stats(engine).catch(() => null)).slice(0, 1500)}\nlog ${engine.log.join('').slice(-3000)}`;
    expect(resolved, await why()).toHaveLength(1);
    expect(resolved[0].reason).toBe('rule_disabled');
    const disabledAction = (await l.actions()).filter((a) => a.rule_id === absenceId && a.transition === 'RESOLVED');
    expect(disabledAction).toHaveLength(1);
    expect(disabledAction[0].payload).toMatchObject({ reason: 'rule_disabled', transition: 'RESOLVED' });
    expect((await l.states())[absenceId]).toBe('RESOLVED');
    expect(await metricValue(engine, 'ep_rule_reloads_total')).toBeGreaterThanOrEqual(2); // start + config_changed
    await l.stopEngines();
  }, 120_000);

  it('[G22.storm] alert storm: action rate 1/min -> the first action pending, the rest suppressed (recorded), one storm summary per minute', async () => {
    const limits = { rate_per_s: 100, burst: 200, max_payload_bytes: 65_536, max_inflight: 64, action_rate_per_min: 1, action_concurrency: 4, max_rules: 100 };
    expect((await l.call('PUT', '/limits', limits)).status).toBe(200);
    await l.resetEngineState();
    // the threshold rule only (the absence rule was disabled above): FIRING w1, RESOLVED w2, FIRING w6, RESOLVED w8
    const want1 = want.filter((r) => r.rule_id === thresholdId);
    const engine = l.engine(`storm-${randomUUID().slice(0, 6)}`, { RULE_TENANTS: l.tenant });
    await l.waitTransitions(want1);
    await sleep(1_000);
    const acts = await l.actions();
    const alerts = acts.filter((a) => a.kind === 'alert');
    expect(alerts.map((a) => a.idempotency_key)).toEqual(RulesLane.actionKeys(want1)); // every one recorded
    expect(alerts.filter((a) => a.status === 'pending')).toHaveLength(1);
    expect(alerts.filter((a) => a.status === 'suppressed')).toHaveLength(3);
    const storms = acts.filter((a) => a.kind === 'storm');
    expect(storms).toHaveLength(3); // suppressed in three different window minutes
    expect(storms.every((s) => s.status === 'pending' && s.transition === 'STORM')).toBe(true);
    expect(await l.actionOutboxRows()).toBe(1 + 3); // only pending ones are enqueued
    expect(await metricSeries(engine, 'ep_rule_actions_suppressed_total', `tenant="${l.tenant}",reason="rate"`)).toBe(3);
    await l.stopEngines();
  }, 120_000);

  it('[G22.shards] S6-F5: crash between two shards\' commits (two tenants on two shards): each shard ends with exactly its golden transitions', async () => {
    const r = await twoShardCrashRun('rule-engine:between-shard-commits');
    expect(r.crashed, r.log.slice(-2000)).toBe(true);
    expect(r.shards[0]).not.toBe(r.shards[1]);
    expect(r.atCrash).toBeLessThan(r.want); // it really died between the shards
    expect(strip(r.got[0])).toEqual(strip(r.wants[0]));
    expect(strip(r.got[1])).toEqual(strip(r.wants[1]));
  }, 240_000);
});
