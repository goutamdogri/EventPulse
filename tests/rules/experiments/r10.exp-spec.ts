// R10 Webhook endpoint failures (experiment driver, not a test: run by loadtests/k6/stage-5/R10/run.sh through
// vitest.config.r10.ts, never by `make rules-e2e`). It reuses the notifier e2e lane (src/notifier-harness.ts): admin-api,
// outbox-relay, a webhook-sim in this process, throw-away actions / retry / DLQ topics on the TEST database, and the
// notifier process (on R10_NOTIFIER_PORT, default 8070, scraped by Prometheus job eventpulse-notifier).
//
// Tenants: 3 healthy (one endpoint each, sim mode ok, max_concurrency 8, action_concurrency 16) and 1 "bad" tenant whose
// endpoint is put in a failure mode. Per cell (mode x protection), one fresh notifier and fresh topics:
//
//   0 .. BASE s           healthy only (HEALTHY_RATE actions/s over the 3 tenants)      -> healthy baseline latency
//   BASE .. BASE+FAULT s  + the bad tenant (BAD_RATE actions/s), its endpoint in MODE    -> healthy latency under fault
//   at BASE+FAULT         the bad endpoint is fixed (sim mode ok) and the bad tenant stops sending
//   .. +RECOVERY s        healthy only again; then wait (DRAIN s max) until every bad key is delivered or dead-lettered
//   DLQ replay            if anything was dead-lettered: dlq-replay --source-topic <dlq> --tenant bad --execute, then
//                         wait until those keys are delivered; count deliveries vs effective (duplicates)
//
// protection:  protected    the defaults: bad endpoint max_concurrency 2, timeout_ms 2000; bad tenant action_concurrency
//                           4; breaker 5 failures in a row or > 50 % (min 10 calls)
//              unprotected  bad endpoint max_concurrency 32, timeout_ms 15000; bad tenant action_concurrency 256;
//                           breaker off (BREAKER_FAILURES=1000000, BREAKER_ERROR_RATE=0)
// Scaled timers for both (production: retries 10 s / 60 s / 5 min, breaker 30 s -> 5 min): ACTION_RETRY_DELAYS_MS
// 1000,3000,6000 and BREAKER_OPEN_MS 3000 doubling to 15000.
import { spawn } from 'node:child_process';
import { appendFileSync, existsSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { createKafka, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, SUBJECT_ACTIONS_PENDING, latestSchema } from '@eventpulse/schema';
import { metricValue } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { metricSeries } from '../src/harness.js';
import { NotifierLane } from '../src/notifier-harness.js';
import type { ActionMsg } from '../src/notifier-harness.js';

const env = process.env;
const OUT = env.R10_OUT ?? '/dev/stdout';
const MODES = (env.R10_MODES ?? 'ok,status:500,slow:5000,hang,flaky:0.3,status:400').split(',');
const PROTECTIONS = (env.R10_PROTECTIONS ?? 'protected,unprotected').split(',');
const REPS = Number(env.R10_REPS ?? 3);
const BASE_S = Number(env.R10_BASE_S ?? 10);
const FAULT_S = Number(env.R10_FAULT_S ?? 20);
const RECOVERY_S = Number(env.R10_RECOVERY_S ?? 15);
const DRAIN_S = Number(env.R10_DRAIN_S ?? 60);
const HEALTHY_RATE = Number(env.R10_HEALTHY_RATE ?? 15);
const BAD_RATE = Number(env.R10_BAD_RATE ?? 20);
const PORT = env.R10_NOTIFIER_PORT ?? '8070';
const TICK_MS = 200;

const COLS = ['ts', 'rep', 'mode', 'protection', 'cell_start', 'fault_start', 'fix_at', 'cell_end',
  'h_sent', 'h_delivered', 'h_base_p50_ms', 'h_base_p99_ms', 'h_fault_p50_ms', 'h_fault_p99_ms', 'h_fault_max_ms', 'h_fault_over_1s', 'h_recovery_p99_ms',
  'b_sent', 'b_delivered', 'b_dlq', 'b_pending', 'b_attempts', 'b_max_inflight', 'retries', 'breaker_opens', 'deferred_breaker', 'deferred_endpoint_cap', 'deferred_tenant_cap',
  'workers_busy_max', 'first_ok_after_fix_ms', 'drained_after_fix_ms', 'dlq_replayed', 'replay_delivered', 'replay_secs', 'b_effective', 'b_duplicates'];
if (OUT !== '/dev/stdout' && !existsSync(OUT)) writeFileSync(OUT, COLS.join('\t') + '\n');
const emit = (r: Record<string, string | number>) => appendFileSync(OUT, COLS.map((c) => String(r[c] ?? '')).join('\t') + '\n');

const pct = (xs: number[], p: number) => (xs.length === 0 ? NaN : [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.ceil((p / 100) * xs.length) - 1)]);
const LIMITS = (actionConcurrency: number) => ({ rate_per_s: 100, burst: 200, max_payload_bytes: 65_536, max_inflight: 64, action_rate_per_min: 100_000, action_concurrency: actionConcurrency, max_rules: 100 });
const PROTECTION = {
  protected: { endpoint: { max_concurrency: 2, timeout_ms: 2_000 }, actionConcurrency: 4, env: {} as Record<string, string> },
  unprotected: { endpoint: { max_concurrency: 32, timeout_ms: 15_000 }, actionConcurrency: 256, env: { BREAKER_FAILURES: '1000000', BREAKER_ERROR_RATE: '0' } as Record<string, string> },
} as const;

function dlqReplay(args: string[]): Promise<{ code: number | null; out: string }> {
  return new Promise((done) => {
    const p = spawn(process.execPath, ['src/cli.ts', ...args], { cwd: resolve(import.meta.dirname, '../../../tools/dlq-replay'), env: { ...process.env, DLQ_REPLAY_TEXTFILE: 'off', KAFKA_LOG_LEVEL: 'error' }, stdio: ['ignore', 'pipe', 'pipe'] });
    let out = '';
    p.stdout.on('data', (d) => (out += d));
    p.stderr.on('data', (d) => (out += d));
    p.once('exit', (code) => done({ code, out }));
  });
}

/** One long-lived producer (the lane's produce() connects per call: too slow for a steady rate). */
async function producerFor() {
  const serde = new RecordSerde<ActionMsg>(new RegistryClient({ url: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081', timeoutMs: 3_000 }), { subject: SUBJECT_ACTIONS_PENDING, schema: latestSchema(SUBJECT_ACTIONS_PENDING).parsed });
  await serde.init();
  const producer = createKafka({ ...loadKafkaClientConfig(env, 'r10'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 0 } as any);
  await producer.connect();
  return {
    send: (topic: string, actions: ActionMsg[]) => producer.send({ topic, messages: actions.map((a) => ({ key: a.endpoint_id, value: serde.encode(a) })) as any }),
    close: () => producer.disconnect(),
  };
}

async function statusCounts(l: NotifierLane, keys: string[]) {
  const r = await l.rules.lane.pool.query('SELECT status, count(*)::int AS n FROM action_log WHERE idempotency_key = ANY($1) GROUP BY status', [keys]);
  const by: Record<string, number> = Object.fromEntries(r.rows.map((x) => [x.status, x.n]));
  return { delivered: by.delivered ?? 0, dlq: by.dlq ?? 0, final: (by.delivered ?? 0) + (by.dlq ?? 0) };
}

describe('R10 webhook endpoint failures', () => {
  it('matrix', { timeout: 6 * 3_600_000 }, async () => {
    const l = await NotifierLane.create();
    const prod = await producerFor();
    try {
      const healthyTenants: string[] = [];
      const healthy: string[] = [];
      for (let i = 0; i < 3; i++) {
        const t = await l.tenantNamed(`r10h${i}`);
        healthyTenants.push(t);
        healthy.push(await l.endpoint(`/healthy-${i}`, { max_concurrency: 8 }, t));
        const r = await l.rules.call('PUT', '/limits', LIMITS(16), t);
        if (r.status !== 200) throw new Error(`limits: ${r.status} ${JSON.stringify(r.body)}`);
      }
      const hPaths = healthy.map((_, i) => `/healthy-${i}`);
      const badTenant = await l.tenantNamed('r10bad');

      // cells: the 'ok' control once per rep (protection does not matter with a healthy endpoint), alternated order
      const cells: { rep: number; mode: string; protection: keyof typeof PROTECTION }[] = [];
      for (let rep = 1; rep <= REPS; rep++) {
        const prots = (rep % 2 === 1 ? PROTECTIONS : [...PROTECTIONS].reverse()) as (keyof typeof PROTECTION)[];
        for (const mode of MODES) for (const protection of mode === 'ok' ? [prots[0]] : prots) cells.push({ rep, mode, protection });
      }

      let cellNo = 0;
      for (const c of cells) {
        cellNo++;
        const p = PROTECTION[c.protection];
        await l.freshTopics();
        const badPath = `/bad-${cellNo}`;
        const bad = await l.endpoint(badPath, p.endpoint, badTenant);
        const lr = await l.rules.call('PUT', '/limits', LIMITS(p.actionConcurrency), badTenant);
        if (lr.status !== 200) throw new Error(`limits: ${lr.status} ${JSON.stringify(lr.body)}`);
        l.sim.setMode(c.mode, badPath);
        const n: NodeProcess = l.notifier(`r10-${cellNo}-${randomUUID().slice(0, 6)}`, {
          PORT,
          ACTION_RETRY_DELAYS_MS: '1000,3000,6000',
          BREAKER_OPEN_MS: '3000',
          BREAKER_MAX_OPEN_MS: '15000',
          ...p.env,
        });
        // warm-up (not measured): the consumer group join
        const warm = healthy.map((e, i) => ({ ...l.action(e), tenant_id: healthyTenants[i] }));
        await prod.send(l.topic, warm);
        await l.waitFinal(warm.map((a) => a.idempotency_key), 60_000);

        const hKeys: string[] = [];
        const bKeys: string[] = [];
        let busyMax = 0;
        let sampling = true;
        const sampler = (async () => {
          while (sampling) {
            busyMax = Math.max(busyMax, await metricValue(n, 'ep_notifier_workers_busy').catch(() => 0));
            await sleep(250);
          }
        })();

        const cellStart = Date.now();
        const faultStart = cellStart + BASE_S * 1_000;
        const fixAt = faultStart + FAULT_S * 1_000;
        const sendUntil = fixAt + RECOVERY_S * 1_000;
        let hAcc = 0;
        let bAcc = 0;
        let fixed = false;
        for (let t = cellStart; t < sendUntil; t += TICK_MS) {
          const wait = t - Date.now();
          if (wait > 0) await sleep(wait);
          const now = Date.now();
          if (now >= fixAt && !fixed) {
            l.sim.setMode('ok', badPath); // "the endpoint owner fixes it"
            fixed = true;
          }
          const batch: ActionMsg[] = [];
          hAcc += (HEALTHY_RATE * TICK_MS) / 1_000;
          while (hAcc >= 1) {
            const i = hKeys.length % 3;
            const a = { ...l.action(healthy[i]), tenant_id: healthyTenants[i] };
            hKeys.push(a.idempotency_key);
            batch.push(a);
            hAcc--;
          }
          if (now >= faultStart && now < fixAt) {
            bAcc += (BAD_RATE * TICK_MS) / 1_000;
            while (bAcc >= 1) {
              const a = { ...l.action(bad), tenant_id: badTenant };
              bKeys.push(a.idempotency_key);
              batch.push(a);
              bAcc--;
            }
          }
          if (batch.length > 0) await prod.send(l.topic, batch);
        }
        if (!fixed) l.sim.setMode('ok', badPath);

        // drain: healthy all final, bad all final (or DRAIN_S)
        const drainUntil = Date.now() + DRAIN_S * 1_000;
        let drainedAt = NaN;
        for (;;) {
          const b = await statusCounts(l, bKeys);
          const h = await statusCounts(l, hKeys);
          if (b.final === bKeys.length && h.final === hKeys.length) { drainedAt = Date.now(); break; }
          if (Date.now() > drainUntil) break;
          await sleep(250);
        }
        sampling = false;
        await sampler;
        const b = await statusCounts(l, bKeys);
        const h = await statusCounts(l, hKeys);

        // healthy latency by window, from the sim's records (created_at -> received with a 200)
        const hRec = hPaths.flatMap((pth) => l.sim.received(pth)).filter((d) => d.answered === 200);
        const lat = (from: number, to: number) => hRec.map((d) => ({ c: Date.parse((d.body as any).created_at), at: Date.parse(d.at) })).filter((x) => x.c >= from && x.c < to).map((x) => x.at - x.c);
        const base = lat(cellStart, faultStart);
        const fault = lat(faultStart, fixAt);
        const recovery = lat(fixAt, sendUntil);
        const bRec = l.sim.received(badPath);
        const firstOk = bRec.find((d) => d.answered === 200 && Date.parse(d.at) >= fixAt);
        const metrics = {
          retries: await metricValue(n, 'ep_notifier_retry_total'),
          breaker_opens: await metricSeries(n, 'ep_notifier_breaker_transitions_total', 'to="open"'),
          deferred_breaker: await metricSeries(n, 'ep_notifier_deferred_total', 'reason="breaker"'),
          deferred_endpoint_cap: await metricSeries(n, 'ep_notifier_deferred_total', 'reason="endpoint_cap"'),
          deferred_tenant_cap: await metricSeries(n, 'ep_notifier_deferred_total', 'reason="tenant_cap"'),
        };

        // DLQ replay (the endpoint is fixed by now)
        let replayed = 0;
        let replayDelivered = 0;
        let replaySecs = 0;
        if (b.dlq > 0) {
          const r0 = Date.now();
          const r = await dlqReplay(['replay', '--source-topic', l.dlqTopic, '--tenant', badTenant, '--execute', '--yes', '--rate', '0', '--json']);
          if (r.code !== 0) console.error(`dlq-replay exit ${r.code}: ${r.out.slice(-1500)}`);
          const m = r.out.match(/"replayed"\s*:\s*(\d+)/);
          replayed = m ? Number(m[1]) : NaN;
          const until = Date.now() + DRAIN_S * 1_000;
          let s = await statusCounts(l, bKeys);
          while (Date.now() < until && s.delivered < bKeys.length) { await sleep(250); s = await statusCounts(l, bKeys); }
          replayDelivered = s.delivered - b.delivered;
          replaySecs = (Date.now() - r0) / 1_000;
        }
        await l.stop();
        const st = l.sim.stats(badPath);
        emit({
          ts: new Date().toISOString(), rep: c.rep, mode: c.mode, protection: c.mode === 'ok' ? 'control' : c.protection,
          cell_start: Math.floor(cellStart / 1_000), fault_start: Math.floor(faultStart / 1_000), fix_at: Math.floor(fixAt / 1_000), cell_end: Math.ceil(Date.now() / 1_000),
          h_sent: hKeys.length, h_delivered: h.delivered,
          h_base_p50_ms: pct(base, 50), h_base_p99_ms: pct(base, 99), h_fault_p50_ms: pct(fault, 50), h_fault_p99_ms: pct(fault, 99),
          h_fault_max_ms: fault.length ? Math.max(...fault) : NaN, h_fault_over_1s: fault.filter((x) => x > 1_000).length, h_recovery_p99_ms: pct(recovery, 99),
          b_sent: bKeys.length, b_delivered: b.delivered, b_dlq: b.dlq, b_pending: bKeys.length - b.final, b_attempts: st.deliveries, b_max_inflight: st.maxConcurrent,
          ...metrics, workers_busy_max: busyMax,
          first_ok_after_fix_ms: firstOk ? Date.parse(firstOk.at) - fixAt : NaN, drained_after_fix_ms: Number.isNaN(drainedAt) ? NaN : drainedAt - fixAt,
          dlq_replayed: replayed, replay_delivered: replayDelivered, replay_secs: replaySecs.toFixed(1), b_effective: st.effective, b_duplicates: st.duplicates,
        });
      }
    } finally {
      await prod.close().catch(() => undefined);
      await l.cleanup();
    }
  });
});
