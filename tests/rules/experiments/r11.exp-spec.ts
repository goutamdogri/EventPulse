// R11 Alert storm (experiment driver, not a test: run by loadtests/k6/stage-5/R11/run.sh through vitest.config.r11.ts,
// never by `make rules-e2e`). The whole outbound path on the notifier e2e lane (src/notifier-harness.ts):
//   scripted aggregates.out -> rule-engine (:R11_ENGINE_PORT, default 8061) -> actions + outbox rows -> outbox-relay ->
//   actions topic -> notifier (:R11_NOTIFIER_PORT, default 8070) -> webhook-sim (in this process)
//
// Tenants: one "storm" tenant per level N (R11_LEVELS, default 100,1000,5000) with N identical rules (count of
// r11.err > 10, for 1, clear 1) on one endpoint, and one "quiet" tenant with 1 such rule on its own endpoint.
// Per cell (level x variant): the engine is (re)started with RULE_TENANTS = quiet + that storm tenant, resuming its
// offsets, and three windows of event time are produced (cell k starts 10 minutes of event time after cell k-1):
//   w0  count 5 for both tenants (nothing)                    -> warm-up
//   w1  count 50 for both: every rule FIRING at once          -> the storm (N FIRING actions + 1 quiet)
//   w2  count 5 for both: every rule RESOLVED                 -> the second storm (produced once w1 drained, >= GAP_S)
// variants:  limit   ACTION_RATE_LIMIT_ENABLED=true, the storm tenant's action_rate_per_min 60 (the default): its
//                    Redis bucket is cleared before the cell, so 60 pending, the rest suppressed + 1 storm summary
//            nolimit ACTION_RATE_LIMIT_ENABLED=false: every action is enqueued (the notifier's tenant cap of 4 is the
//                    only bound left)
// Measured per cell: quiet tenant end to end (window produced -> webhook received), storm actions by status, engine
// commit time of the storm, outbox backlog (max unpublished rows, oldest age), notifier lag on the actions topic,
// drain time, deferrals at the notifier.
import { appendFileSync, existsSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { Redis } from 'ioredis';
import { metricValue } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { groupOffsets, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { MIN, PARTITIONS, PROBE, metricSeries, produce } from '../src/harness.js';
import type { Agg, Placed } from '../src/harness.js';
import { NotifierLane } from '../src/notifier-harness.js';

const env = process.env;
const OUT = env.R11_OUT ?? '/dev/stdout';
const LEVELS = (env.R11_LEVELS ?? '100,1000,5000').split(',').map(Number);
const VARIANTS = (env.R11_VARIANTS ?? 'limit,nolimit').split(',');
const REPS = Number(env.R11_REPS ?? 3);
const GAP_S = Number(env.R11_GAP_S ?? 20);
const DRAIN_S = Number(env.R11_DRAIN_S ?? 240);
const ACTION_RATE = Number(env.R11_ACTION_RATE ?? 60);
const ENGINE_PORT = env.R11_ENGINE_PORT ?? '8061';
const NOTIFIER_PORT = env.R11_NOTIFIER_PORT ?? '8070';
const REDIS_URL = env.TEST_REDIS_URL ?? 'redis://localhost:6379/15';
const T0 = Date.UTC(2026, 11, 5, 9, 0);
const TYPE = 'r11.err';

const COLS = ['ts', 'rep', 'level', 'variant', 'cell_start', 'w1_at', 'w2_at', 'cell_end',
  'storm_transitions', 'storm_enqueued', 'storm_suppressed', 'storm_summaries', 'storm_delivered', 'storm_dlq', 'outbox_rows',
  'engine_commit_w1_ms', 'engine_commit_w2_ms', 'outbox_max_unpublished', 'outbox_max_age_s', 'notifier_max_lag', 'held_max',
  'deferred_tenant_cap', 'drain_w1_ms', 'drain_w2_ms',
  'quiet_fire_e2e_ms', 'quiet_fire_notify_ms', 'quiet_resolve_e2e_ms', 'quiet_resolve_notify_ms', 'quiet_delivered', 'suppressed_metric'];
if (OUT !== '/dev/stdout' && !existsSync(OUT)) writeFileSync(OUT, COLS.join('\t') + '\n');
const emit = (r: Record<string, string | number>) => appendFileSync(OUT, COLS.map((c) => String(r[c] ?? '')).join('\t') + '\n');

const agg = (tenant: string, type: string, start: number, src: number, cnt: number): Agg => ({
  tenant_id: tenant, type, window: '1m', window_start: start, window_end: start + MIN, src_partition: src, cnt, value_cnt: cnt, sum_value: cnt, min_value: 1, max_value: 1,
  max_received_at: start + 1_000, contributions: cnt, version: 2 * cnt + 1, is_final: true, kind: 'final', watermark_ms: start + MIN, emitted_at: Date.now(), processor_id: 'r11',
});
/** One window: the two tenants' finals, then a probe on every partition (closes the window). */
const windowRecords = (start: number, tenants: string[], cnt: number): Placed[] => [
  ...tenants.map((t, i) => ({ partition: i % PARTITIONS, record: agg(t, TYPE, start, 0, cnt) })),
  ...Array.from({ length: PARTITIONS }, (_, p) => ({ partition: p, record: agg(PROBE, 'probe', start, p, 1) })),
];

const LIMITS = { rate_per_s: 100, burst: 200, max_payload_bytes: 65_536, max_inflight: 64, action_rate_per_min: ACTION_RATE, action_concurrency: 4, max_rules: 10_000 };
const RULE = (endpoint: string, i: number) => ({ name: `r11 ${i}`, metric: 'count', event_type: TYPE, window: '1m', condition: { op: '>', value: 10 }, for_windows: 1, clear_windows: 1, cooldown_s: 0, action: { type: 'webhook', endpoint_id: endpoint }, severity: 'warning' });

async function pool<T>(items: T[], n: number, fn: (x: T) => Promise<void>) {
  let i = 0;
  await Promise.all(Array.from({ length: n }, async () => { while (i < items.length) await fn(items[i++]); }));
}

describe('R11 alert storm', () => {
  it('matrix', { timeout: 6 * 3_600_000 }, async () => {
    const l = await NotifierLane.create();
    const r = l.rules;
    const q = (sql: string, args: unknown[]) => r.lane.pool.query(sql, args);
    const redis = new Redis(REDIS_URL);
    let notifier: NodeProcess | null = null;
    try {
      // tenants, endpoints, limits, rules (through the admin API, like a customer would)
      const quiet = await l.tenantNamed('r11quiet');
      const quietEp = await l.endpoint('/quiet', { max_concurrency: 8 }, quiet);
      if ((await r.call('PUT', '/limits', LIMITS, quiet)).status !== 200) throw new Error('quiet limits');
      if ((await r.call('POST', '/rules', RULE(quietEp, 0), quiet)).status !== 201) throw new Error('quiet rule');
      const storm: Record<number, { tenant: string; path: string }> = {};
      for (const n of LEVELS) {
        const t = await l.tenantNamed(`r11storm${n}`);
        const path = `/storm-${n}`;
        const ep = await l.endpoint(path, { max_concurrency: 8 }, t);
        if ((await r.call('PUT', '/limits', LIMITS, t)).status !== 200) throw new Error('storm limits');
        const t0 = Date.now();
        await pool(Array.from({ length: n }, (_, i) => i), 8, async (i) => {
          const res = await r.call('POST', '/rules', RULE(ep, i), t);
          if (res.status !== 201) throw new Error(`rule ${i}: ${res.status} ${JSON.stringify(res.body)}`);
        });
        console.log(`[r11] ${n} rules for ${t} in ${((Date.now() - t0) / 1000).toFixed(1)} s`);
        storm[n] = { tenant: t, path };
      }

      const nGroup = `r11-notifier-${randomUUID().slice(0, 6)}`;
      notifier = l.notifier(nGroup, { ACTIONS_TOPIC: r.actionsTopic, PORT: NOTIFIER_PORT });
      const lock = `r11-${randomUUID().slice(0, 6)}`;

      const cells: { rep: number; level: number; variant: string }[] = [];
      for (let rep = 1; rep <= REPS; rep++) {
        const vs = rep % 2 === 1 ? VARIANTS : [...VARIANTS].reverse();
        for (const level of LEVELS) for (const variant of vs) cells.push({ rep, level, variant });
      }

      let k = 0;
      for (const c of cells) {
        const base = T0 + k * 10 * MIN;
        k++;
        const st = storm[c.level];
        const tenants = [st.tenant, quiet];
        if (c.variant === 'limit') {
          const keys = await redis.keys(`*act:${st.tenant}*`);
          if (keys.length > 0) await redis.del(...keys);
        }
        const engine = r.engine(lock, { PORT: ENGINE_PORT, RULE_TENANTS: tenants.join(','), ACTION_RATE_LIMIT_ENABLED: c.variant === 'limit' ? 'true' : 'false' });
        const cellStart = Date.now();
        const since = new Date(cellStart);

        // sampler: outbox backlog, notifier lag, held records
        let sampling = true;
        const mx = { unpub: 0, age: 0, lag: 0, held: 0 };
        const sampler = (async () => {
          while (sampling) {
            const o = (await q("SELECT count(*)::int AS n, COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float AS age FROM outbox WHERE topic = $1 AND published_at IS NULL", [r.actionsTopic])).rows[0];
            mx.unpub = Math.max(mx.unpub, o.n);
            mx.age = Math.max(mx.age, o.age);
            const g = await groupOffsets(nGroup, r.actionsTopic).catch(() => []);
            mx.lag = Math.max(mx.lag, g.reduce((s, p) => s + Math.max(0, p.end - p.committed), 0));
            mx.held = Math.max(mx.held, await metricValue(notifier!, 'ep_notifier_held_records').catch(() => 0));
            await sleep(250);
          }
        })();
        const defer0 = await metricSeries(notifier, 'ep_notifier_deferred_total', 'reason="tenant_cap"');

        const stormTransitions = async () => (await q('SELECT count(*)::int AS n FROM alert_transitions WHERE tenant_id = $1 AND window_start >= $2', [st.tenant, new Date(base)])).rows[0].n;
        const stormPendingLeft = async () => (await q("SELECT count(*)::int AS n FROM actions WHERE tenant_id = $1 AND created_at >= $2 AND status = 'pending'", [st.tenant, since])).rows[0].n;
        const quietReceipt = (transition: string, after: number) => l.sim.received('/quiet').find((d) => d.answered === 200 && (d.body as any).transition === transition && Date.parse(d.at) >= after);

        // w0 warm-up: wait until the engine evaluated it (quiet has no transition there; wait on the watermark)
        await produce(r.topic, windowRecords(base, tenants, 5));
        const warmUntil = Date.now() + 60_000;
        while (Date.now() < warmUntil && !(((await engine.json('/debug/stats').catch(() => null)) as any)?.eval_watermark_ms >= base + MIN)) await sleep(200);

        const phase = async (start: number, cnt: number, wantPerRule: number, transition: string) => {
          const at = Date.now();
          await produce(r.topic, windowRecords(start, tenants, cnt));
          const until = at + DRAIN_S * 1_000;
          let committed = NaN;
          let drained = NaN;
          while (Date.now() < until) {
            if (Number.isNaN(committed) && (await stormTransitions()) >= wantPerRule * c.level) committed = Date.now() - at;
            if (!Number.isNaN(committed) && quietReceipt(transition, at) && (await stormPendingLeft()) === 0) { drained = Date.now() - at; break; }
            await sleep(250);
          }
          const rec = quietReceipt(transition, at);
          return { at, committed, drained, e2e: rec ? Date.parse(rec.at) - at : NaN, notify: rec ? Date.parse(rec.at) - Date.parse((rec.body as any).created_at) : NaN };
        };
        // per rule: w1 PENDING + FIRING (for 1), w2 RESOLVED
        const p1 = await phase(base + MIN, 50, 2, 'FIRING');
        const wait2 = p1.at + GAP_S * 1_000 - Date.now();
        if (wait2 > 0) await sleep(wait2);
        const p2 = await phase(base + 2 * MIN, 5, 3, 'RESOLVED');
        sampling = false;
        await sampler;

        const a = (await q("SELECT kind, status, count(*)::int AS n FROM actions WHERE tenant_id = $1 AND created_at >= $2 GROUP BY kind, status", [st.tenant, since])).rows;
        const cnt = (pred: (x: any) => boolean) => a.filter(pred).reduce((s, x) => s + x.n, 0);
        const outboxRows = (await q('SELECT count(*)::int AS n FROM outbox WHERE topic = $1 AND created_at >= $2', [r.actionsTopic, since])).rows[0].n;
        const quietDelivered = (await q("SELECT count(*)::int AS n FROM actions WHERE tenant_id = $1 AND created_at >= $2 AND status = 'delivered'", [quiet, since])).rows[0].n;
        const suppressedMetric = await metricSeries(engine, 'ep_rule_actions_suppressed_total', `tenant="${st.tenant}",reason="rate"`).catch(() => NaN);
        await r.stopEngines();
        emit({
          ts: new Date().toISOString(), rep: c.rep, level: c.level, variant: c.variant,
          cell_start: Math.floor(cellStart / 1_000), w1_at: Math.floor(p1.at / 1_000), w2_at: Math.floor(p2.at / 1_000), cell_end: Math.ceil(Date.now() / 1_000),
          storm_transitions: await stormTransitions(),
          storm_enqueued: cnt((x) => x.kind === 'alert' && x.status !== 'suppressed'), storm_suppressed: cnt((x) => x.status === 'suppressed'), storm_summaries: cnt((x) => x.kind === 'storm'),
          storm_delivered: cnt((x) => x.status === 'delivered'), storm_dlq: cnt((x) => x.status === 'dlq'), outbox_rows: outboxRows,
          engine_commit_w1_ms: p1.committed, engine_commit_w2_ms: p2.committed,
          outbox_max_unpublished: mx.unpub, outbox_max_age_s: mx.age.toFixed(2), notifier_max_lag: mx.lag, held_max: mx.held,
          deferred_tenant_cap: (await metricSeries(notifier, 'ep_notifier_deferred_total', 'reason="tenant_cap"')) - defer0,
          drain_w1_ms: p1.drained, drain_w2_ms: p2.drained,
          quiet_fire_e2e_ms: p1.e2e, quiet_fire_notify_ms: p1.notify, quiet_resolve_e2e_ms: p2.e2e, quiet_resolve_notify_ms: p2.notify,
          quiet_delivered: quietDelivered, suppressed_metric: suppressedMetric,
        });
      }
    } finally {
      redis.disconnect();
      await l.stop().catch(() => undefined);
      await r.stopEngines().catch(() => undefined);
      // the storm tenants' rows (the lane's cleanup removes its own tenant's)
      await r.lane.pool.query("DELETE FROM alert_transitions WHERE tenant_id LIKE 'r11%'").catch(() => undefined);
      await r.lane.pool.query("DELETE FROM alerts WHERE tenant_id LIKE 'r11%'").catch(() => undefined);
      await r.lane.pool.query("DELETE FROM actions WHERE tenant_id LIKE 'r11%'").catch(() => undefined);
      await r.lane.pool.query("DELETE FROM action_log WHERE tenant_id LIKE 'r11%'").catch(() => undefined);
      await r.lane.pool.query('DELETE FROM rule_engine_offsets WHERE topic = $1', [r.topic]).catch(() => undefined);
      await l.cleanup();
    }
  });
});
