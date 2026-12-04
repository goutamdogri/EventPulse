// S5-F8 (step 9b): the notifier end to end: actions.pending (Avro) -> notifier process -> webhook-sim, with Postgres
// action_log. Delivery outcomes, timeouts, response cap, duplicate messages, and a restart at every notifier crash
// point (the sim's effective deliveries per Idempotency-Key stay 1).
import { randomUUID } from 'node:crypto';
import { CRASH_POINTS } from '@eventpulse/fault-injector';
import { metricValue } from '../../correctness/src/outbox.js';
import { sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { NotifierLane } from '../src/notifier-harness.js';

describe('notifier (S5-F8)', () => {
  let l: NotifierLane;

  beforeAll(async () => {
    l = await NotifierLane.create();
  }, 120_000);

  afterAll(async () => {
    await l?.cleanup();
  });

  it('delivers with Idempotency-Key; transient then success; permanent 400; timeout at timeout_ms; big response capped; one effective delivery for a duplicated message', async () => {
    const ok = await l.endpoint('/ok');
    const flaky = await l.endpoint('/flaky');
    const bad = await l.endpoint('/bad');
    const hang = await l.endpoint('/hang', { timeout_ms: 500 });
    const big = await l.endpoint('/big');
    l.sim.setMode('fail-n:2', '/flaky');
    l.sim.setMode('status:400', '/bad');
    l.sim.setMode('hang', '/hang');
    l.sim.setMode('big:5000000', '/big');
    const a = { ok: l.action(ok), flaky: l.action(flaky), bad: l.action(bad), hang: l.action(hang), big: l.action(big) };
    await l.produce([...Object.values(a), a.ok]); // a.ok twice: the same message produced again
    const n = l.notifier(`notifier-e2e-${randomUUID().slice(0, 6)}`, { NOTIFIER_INPROCESS_RETRIES: '2' });
    const t0 = Date.now();
    const log = await l.waitFinal(Object.values(a).map((x) => x.idempotency_key));
    const took = Date.now() - t0;

    expect(log.get(a.ok.idempotency_key)).toMatchObject({ status: 'delivered', attempts: 1, last_status_code: 200 });
    expect(log.get(a.flaky.idempotency_key)).toMatchObject({ status: 'delivered', attempts: 3 });
    expect(log.get(a.bad.idempotency_key)).toMatchObject({ status: 'failed', attempts: 1, last_status_code: 400, last_error: 'http_400' });
    expect(log.get(a.hang.idempotency_key)).toMatchObject({ status: 'failed', attempts: 3 });
    expect(log.get(a.hang.idempotency_key)!.last_error).toMatch(/^transient_exhausted:timeout/);
    expect(log.get(a.big.idempotency_key)).toMatchObject({ status: 'delivered', last_status_code: 200 });
    expect(took).toBeLessThan(20_000); // 3 x 500 ms timeouts, not the sim's forever

    const got = l.sim.received('/ok');
    expect(got[0]).toMatchObject({ idempotencyKey: a.ok.idempotency_key, deliveryId: a.ok.action_id, attempt: 1, body: { type: 'alert.firing', tenant_id: l.tenant } });
    expect(got[0].headers['user-agent']).toBe('EventPulse-Webhooks/1');
    await sleep(1_000); // the duplicated message is processed after its first copy
    expect(l.sim.stats('/ok')).toMatchObject({ deliveries: 1, effective: 1, duplicates: 0 });
    expect(await metricValue(n, 'ep_notifier_duplicates_suppressed_total')).toBe(1);
    expect(l.sim.received('/bad')).toHaveLength(1); // permanent: no retry
    await l.stop();
  }, 120_000);

  it('an endpoint disabled through the admin API: its actions go to dlq without a request (config.changed invalidates the cache)', async () => {
    const ep = await l.endpoint('/off');
    const n = l.notifier(`notifier-e2e-${randomUUID().slice(0, 6)}`);
    const first = l.action(ep);
    await l.produce([first]);
    await l.waitFinal([first.idempotency_key]); // loads and caches the endpoint (enabled)
    expect((await l.rules.call('PUT', `/endpoints/${ep}`, { url: l.sim.url('/off'), enabled: false })).status).toBe(200);
    const until = Date.now() + 20_000;
    let result = '';
    while (Date.now() < until && result !== 'dlq') {
      const a = l.action(ep);
      await l.produce([a]);
      result = (await l.waitFinal([a.idempotency_key])).get(a.idempotency_key)!.status;
    }
    expect(result).toBe('dlq');
    void n;
    await l.stop();
  }, 120_000);

  for (const point of CRASH_POINTS.filter((p) => p.component === 'notifier')) {
    it(`restart after a crash at ${point.name}: every action delivered, one effective delivery per key`, async () => {
      const path = `/crash-${point.name.split(':')[1]}`;
      const ep = await l.endpoint(path);
      const actions = Array.from({ length: 20 }, () => l.action(ep));
      await l.produce(actions);
      const group = `notifier-crash-${randomUUID().slice(0, 6)}`;
      const crashing = l.notifier(group, { DEBUG_FAULTS: 'true', FAULTS: `${point.name}@5` });
      const exit = await Promise.race([crashing.exited, sleep(60_000).then(() => null)]);
      expect(exit?.signal, crashing.log.join('').slice(-2000)).toBe('SIGKILL');
      expect(crashing.log.join('')).toContain(`CRASH_AT=${point.name}`);
      l.notifier(group);
      const log = await l.waitFinal(actions.map((a) => a.idempotency_key));
      expect([...log.values()].every((r) => r.status === 'delivered')).toBe(true);
      const s = l.sim.stats(path);
      expect(s.effective).toBe(20);
      const perKey = new Map<string, number>();
      for (const d of l.sim.received(path)) if (d.answered === 200) perKey.set(d.idempotencyKey!, (perKey.get(d.idempotencyKey!) ?? 0) + 1);
      // after-deliver-before-mark: the 5th action was delivered twice (at-least-once); the receiver dedups by key
      if (point.name === 'notifier:after-deliver-before-mark') expect(s.duplicates).toBeGreaterThanOrEqual(1);
      else expect(s.duplicates).toBe(0);
      expect(perKey.size).toBe(20);
      await l.stop();
    }, 120_000);
  }
});
