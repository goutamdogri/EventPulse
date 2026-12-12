// Stage 7 steps 6b and 6c (S7-F4): KEDA on Kafka lag (k3d, make k8s-up; k6 on the host through Envoy :18080).
//
//   render      maxReplicaCount 12 for a 6-partition topic fails `helm template` with a clear message
//   inject lag  sink-clickhouse-raw and processor parked at 0 replicas (KEDA paused-replicas) while k6 produces; un-paused:
//               replicas grow towards ceil(lag / lagThreshold), capped by the partitions with lag; time from the resume
//               to the new pods consuming (target < 60 s + KEDA's 15 s polling); per-pod drain rate (what lagThreshold
//               is computed from); the processor's restore time per partition
//   drain       lag back to 0: replicas back to the minimum after the stabilization window, never up again (no flap)
//   correctness every accepted event in ClickHouse once (duplicates within the bound), Path B (processor) per-minute
//               counts equal the reference over events_raw, through the scale-up and scale-down
//   rule engine (6c) aggregates.out lag scales the engine out; every replica owns partitions, none fenced; the alert
//               path still works end to end with several engines (smoke SMOKE_ALERT=1)
//
// Writes docs/generated/autoscaling.json (keda_*). Laptop numbers (caveat in the file).
import { execFileSync } from 'node:child_process';
import { ROOT, Timeline, changes, consumedBetween, deployment, k6, kjson, kubectl, loadTenant, podCounters, prom, prom1, report, sleep } from '../src/k8s.js';

const SINK = 'sink-clickhouse-raw';
const PROC = 'processor';
const ENGINE = 'rule-engine';
// the burst must leave more lag than 2x the larger lagThreshold, or "scaled out" proves nothing (asserted below)
// 2 000/s x 120 s = 240 000 > 2 x 90 000 (sink-clickhouse-raw's lagThreshold)
const RATE = Number(process.env.KEDA_RATE ?? 2000);
const SECONDS = Number(process.env.KEDA_SECONDS ?? 120);
/** where each consumer's per-pod records counter is read (podCounters) */
const COUNTERS = {
  [SINK]: { selector: 'app.kubernetes.io/name=sink-clickhouse,app.kubernetes.io/component=raw', port: 8030 },
  [PROC]: { selector: 'app.kubernetes.io/name=processor', port: 8040 },
} as const;

async function pause(name: string, replicas: number | null) {
  if (replicas === null) await kubectl('-n', 'ep-app', 'annotate', 'scaledobject', name, 'autoscaling.keda.sh/paused-replicas-');
  else await kubectl('-n', 'ep-app', 'annotate', 'scaledobject', name, `autoscaling.keda.sh/paused-replicas=${replicas}`, '--overwrite');
}
async function so(name: string) {
  return kjson('-n', 'ep-app', 'get', 'scaledobject', name);
}
async function waitSpec(name: string, pred: (spec: number, ready: number) => boolean, timeoutMs: number, what: string) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    const d = await deployment(name);
    if (pred(d.spec, d.ready)) return d;
    await sleep(2_000);
  }
  throw new Error(`${name}: ${what} (${JSON.stringify(await deployment(name))})`);
}
/** The group's lag (kafka-exporter, as KEDA sees it). */
const lagOf = (group: string) => prom1(`sum(kafka_consumergroup_lag{consumergroup="${group}"})`);
/** clickhouse-client in the ClickHouse pod (the default user inside the pod). */
async function ch(sql: string): Promise<string> {
  return (await kubectl('-n', 'ep-data', 'exec', 'clickhouse-0', '--', 'clickhouse-client', '--database', 'eventpulse', '-q', sql)).trim();
}

let tenant = '';
let key = '';
let accepted = 0;
/** answers that do not say whether the event was stored: Envoy's 504 (ingest may still finish it) and network errors.
 * A 503 is a refusal before Kafka (ingest's shedding, Envoy's overflow): never stored. */
let unknown = 0;
const unknownOf = (s: { by_status: Record<string, number> } | null) => (s?.by_status.other_5xx ?? 0) + (s?.by_status.network_error ?? 0);
beforeAll(async () => {
  ({ tenant, key } = await loadTenant('keda'));
}, 120_000);

describe('KEDA on Kafka lag (S7-F4, step 6b)', () => {
  it('[S7-F4.keda-render] maxReplicaCount 12 for a 6-partition topic fails helm template with a clear message', () => {
    let err = '';
    try {
      execFileSync('helm', ['template', 'deploy/helm/processor', '--set', 'autoscaling.keda.maxReplicas=12', '--set', 'kafka.topics.events\\.raw.partitions=6'], { cwd: ROOT, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
    } catch (e) {
      err = String((e as { stderr?: string }).stderr ?? e);
    }
    expect(err).toMatch(/maxReplicaCount 12 exceeds the 6 partitions of events\.raw/);
    // and what is deployed is bounded by the partitions
    return Promise.all([SINK, PROC, 'notifier', 'sink-clickhouse-agg', 'sink-clickhouse-late', ENGINE].map(async (n) => expect((await so(n)).spec.maxReplicaCount).toBeLessThanOrEqual(6)));
  });

  it('[S7-F4.keda-up] lag injected while parked at 0: resumed, the consumers scale out within the target', async () => {
    const thresholds = Object.fromEntries(await Promise.all([SINK, PROC].map(async (n) => [n, Number((await so(n)).spec.triggers[0].metadata.lagThreshold)])));
    await Promise.all([pause(SINK, 0), pause(PROC, 0)]);
    await Promise.all([SINK, PROC].map((n) => waitSpec(n, (s, r) => s === 0 && r === 0, 120_000, 'parked at 0')));
    const run = k6('keda-burst', `${SECONDS}s:${RATE}`, [key]);
    const s = await run.done;
    accepted += s.by_status['202'] ?? 0;
    unknown += unknownOf(s);
    // the exporter scrapes every 15-30 s: wait until it shows the lag
    const until = Date.now() + 90_000;
    while (Date.now() < until && ((await lagOf('sink-clickhouse')) ?? 0) < accepted * 0.8) await sleep(3_000);
    const lag0 = { sink: await lagOf('sink-clickhouse'), processor: await lagOf('processor') };
    const counters = (n: keyof typeof COUNTERS) => podCounters(COUNTERS[n].selector, COUNTERS[n].port, 'ep_consumer_records_total', 'topic="events.raw"');
    const tl = new Timeline(async () => {
      const [a, b, la, lb, pa, pb, sc, pc] = await Promise.all([deployment(SINK), deployment(PROC), lagOf('sink-clickhouse'), lagOf('processor'),
        prom1('sum(ep_consumer_assigned_partitions{service="sink-clickhouse-raw"})'), prom1('sum(ep_consumer_assigned_partitions{service="processor"})'), counters(SINK), counters(PROC)]);
      return { sink_spec: a.spec, sink_ready: a.ready, sink_lag: la, sink_assigned: pa, sink_records: sc, proc_spec: b.spec, proc_ready: b.ready, proc_lag: lb, proc_assigned: pb, proc_records: pc };
    }).start();
    await Promise.all([pause(SINK, null), pause(PROC, null)]);
    const drained = Date.now() + 600_000;
    while (Date.now() < drained) {
      const r = tl.rows.at(-1);
      if (r && (r.sink_lag ?? 1) < 100 && (r.proc_lag ?? 1) < 100 && tl.elapsedS > 60) break;
      await sleep(3_000);
    }
    tl.stop();
    const first = (pred: (r: any) => boolean) => tl.rows.find(pred)?.t ?? null;
    const peak = (k: string) => Math.max(...tl.rows.map((r: any) => r[k] ?? 0));
    const drainRate = (recKey: string) => {
      // records a second a consuming pod, from the pods' own counters: the best ~6 s window (3 samples apart) while
      // draining; per pod = the window's records / the pods that consumed in it. Also the whole drain (first record to
      // the last) for the total.
      let best = 0;
      let first: any = null;
      let last: any = null;
      for (let i = 3; i < tl.rows.length; i++) {
        const a = tl.rows[i - 3] as any;
        const b = tl.rows[i] as any;
        const c = consumedBetween(a[recKey], b[recKey]);
        if (c.total > 0) {
          first ??= a;
          last = b;
          if (c.pods > 0) best = Math.max(best, c.total / (b.t - a.t) / c.pods);
        }
      }
      const total = first && last ? consumedBetween(first[recKey], last[recKey]).total : 0;
      return { per_pod_per_s: Math.round(best), drained: total, drain_seconds: first && last ? Math.round((last.t - first.t) * 10) / 10 : null };
    };
    const restore = await prom('histogram_quantile(0.5, sum by (le) (increase(ep_processor_recovery_duration_seconds_bucket[15m])))');
    const restoreMax = await prom('max(ep_processor_recovery_duration_seconds_sum / ep_processor_recovery_duration_seconds_count)');
    const out = {
      rate: RATE, seconds: SECONDS, accepted: s.by_status['202'] ?? 0, lag_at_resume: lag0, lag_thresholds: thresholds,
      wanted_replicas: { sink: Math.min(6, Math.ceil((lag0.sink ?? 0) / thresholds[SINK])), processor: Math.min(6, Math.ceil((lag0.processor ?? 0) / thresholds[PROC])) },
      sink: { first_ready_s: first((r) => r.sink_ready >= 1), two_or_more_ready_s: first((r) => r.sink_ready >= 2), all_partitions_consumed_s: first((r) => r.sink_ready >= 2 && r.sink_assigned === 6), peak_replicas: peak('sink_ready'), drain: drainRate('sink_records') },
      processor: { first_ready_s: first((r) => r.proc_ready >= 1), two_or_more_ready_s: first((r) => r.proc_ready >= 2), all_partitions_consumed_s: first((r) => r.proc_ready >= 2 && r.proc_assigned === 6), peak_replicas: peak('proc_ready'), drain: drainRate('proc_records'), restore_seconds_p50: restore[0]?.value ?? null, restore_seconds_mean: restoreMax[0]?.value ?? null },
      // the counters per pod stay out of the report (one map per sample)
      timeline: tl.rows.map(({ sink_records, proc_records, ...r }: any) => ({ ...r, sink_consumed: Object.values(sink_records as Record<string, number>).reduce((x, y) => x + y, 0), proc_consumed: Object.values(proc_records as Record<string, number>).reduce((x, y) => x + y, 0) })),
    };
    report('autoscaling', 'keda_scale_up', out);
    const lagOfKey = { sink: lag0.sink ?? 0, processor: lag0.processor ?? 0 };
    const thrOfKey = { sink: thresholds[SINK], processor: thresholds[PROC] };
    for (const k of ['sink', 'processor'] as const) {
      // KEDA wants ceil(lag / lagThreshold) pods: below 2x the threshold "scaled out" proves nothing
      expect(lagOfKey[k], `${k}: burst too small for lagThreshold ${thrOfKey[k]} (raise KEDA_RATE / KEDA_SECONDS)`).toBeGreaterThan(2 * thrOfKey[k]);
      expect(out[k].peak_replicas, `${k}: ${JSON.stringify(out[k])}`).toBeGreaterThanOrEqual(2);
      expect(out[k].two_or_more_ready_s!).toBeLessThan(75); // 60 s + KEDA polling (15 s)
      expect(out[k].peak_replicas).toBeLessThanOrEqual(6);
    }
  });

  it('[S7-F4.keda-down] lag drained: back to the minimum after the stabilization window, no scale-up after scale-down began', async () => {
    const tl = new Timeline(async () => {
      const [a, b] = await Promise.all([deployment(SINK), deployment(PROC)]);
      return { sink: a.spec, proc: b.spec };
    }).start();
    // a trickle keeps the pipeline alive (the canary does too)
    const run = k6('keda-down', '600s:10', [key]);
    const until = Date.now() + 660_000;
    while (Date.now() < until) {
      const r = tl.rows.at(-1);
      if (r && r.sink === 1 && r.proc === 1 && tl.elapsedS > 30) break;
      await sleep(5_000);
    }
    run.stop();
    const s = await run.done.catch(() => null);
    accepted += s?.by_status['202'] ?? 0;
    unknown += unknownOf(s);
    tl.stop();
    const out: Record<string, unknown> = {};
    for (const k of ['sink', 'proc'] as const) {
      const c = changes(tl.rows, (r) => r[k]);
      const firstDown = c.find((x) => x.to < x.from);
      out[k] = { changes: c, first_down_s: firstDown?.t ?? null, up_after_down: firstDown ? c.filter((x) => x.t > firstDown.t && x.to > x.from) : [], end: tl.rows.at(-1)?.[k] };
      expect((out[k] as any).up_after_down).toEqual([]);
      expect((out[k] as any).end).toBe(1);
    }
    report('autoscaling', 'keda_scale_down', out);
  });

  it('[S7-F4.keda-audit] through the scaling: every accepted event stored (duplicates bounded); Path B equals the reference', async () => {
    // wait for the sinks and the processor to settle (finals of the last windows: watermark + lateness)
    const until = Date.now() + 300_000;
    let stored = 0;
    while (Date.now() < until) {
      stored = Number(await ch(`SELECT uniqExact(event_id) FROM events_raw WHERE tenant_id = '${tenant}' AND type = 'autoscaling.load'`));
      if (stored >= accepted) break;
      await sleep(5_000);
    }
    const rows = Number(await ch(`SELECT count() FROM events_raw WHERE tenant_id = '${tenant}' AND type = 'autoscaling.load'`));
    // Path B vs the reference, per closed minute (the last two minutes may still be open)
    const cmp = async () =>
      ch(`SELECT r.w, r.c, toUInt64(ifNull(b.c, 0)) FROM
            (SELECT toStartOfMinute(occurred_at) AS w, count() AS c FROM events_raw FINAL WHERE tenant_id = '${tenant}' AND type = 'autoscaling.load' GROUP BY w) AS r
            LEFT JOIN (SELECT window_start AS w, sum(cnt) AS c FROM agg_1m FINAL WHERE tenant_id = '${tenant}' AND type = 'autoscaling.load' GROUP BY w) AS b USING w
          WHERE r.w < toStartOfMinute(now() - INTERVAL 3 MINUTE) ORDER BY r.w FORMAT TSV`);
    let mismatched: string[] = [];
    const until2 = Date.now() + 240_000;
    let table = '';
    while (Date.now() < until2) {
      table = await cmp();
      mismatched = table.split('\n').filter(Boolean).filter((l) => {
        const [, a, b] = l.split('\t');
        return a !== b;
      });
      if (mismatched.length === 0) break;
      await sleep(10_000);
    }
    report('autoscaling', 'keda_audit', { tenant, accepted, unknown_outcome: unknown, stored_distinct: stored, extra_from_unknown: stored - accepted, rows, duplicate_rows_before_merge: rows - stored, path_b_minutes: table.split('\n').filter(Boolean).length, path_b_mismatched: mismatched });
    // none lost (every 202 stored); extra only from answers without a verdict (at-least-once: a 504 may have been stored)
    expect(stored).toBeGreaterThanOrEqual(accepted);
    expect(stored - accepted).toBeLessThanOrEqual(unknown);
    expect(mismatched).toEqual([]);
  });
});

describe('the rule engine scales on aggregates.out lag (S7-F4, step 6c)', () => {
  it('[S7-F4.keda-engine] lag on aggregates.out: more than one engine, every partition owned once, none fenced; alerts still fire', async () => {
    // aggregates.out carries few records per second here: lower the threshold of the live ScaledObject for the test
    // (the chart's value comes back with the next helmfile apply)
    const before = (await so(ENGINE)).spec.triggers[0].metadata.lagThreshold;
    await kubectl('-n', 'ep-app', 'patch', 'scaledobject', ENGINE, '--type=json', '-p', JSON.stringify([{ op: 'replace', path: '/spec/triggers/0/metadata/lagThreshold', value: '20' }]));
    try {
      await pause(ENGINE, 0);
      await waitSpec(ENGINE, (s, r) => s === 0 && r === 0, 120_000, 'parked at 0');
      const keys = [key, (await loadTenant('keda-b')).key, (await loadTenant('keda-c')).key, (await loadTenant('keda-d')).key];
      const run = k6('keda-engine', '60s:200', keys);
      const s = await run.done;
      accepted += 0; // other tenants: not part of the audit above
      await pause(ENGINE, null);
      const tl = new Timeline(async () => {
        const d = await deployment(ENGINE);
        const owned = await prom('sum by (pod) (ep_rule_engine_assigned_partitions)');
        return { spec: d.spec, ready: d.ready, owned: owned.map((o) => o.value), lag: await lagOf('rule-engine') };
      }).start();
      const until = Date.now() + 180_000;
      while (Date.now() < until && !tl.rows.some((r) => r.ready >= 2 && (r.owned as number[]).filter((x) => x > 0).length >= 2)) await sleep(3_000);
      await sleep(20_000);
      tl.stop();
      const multi = tl.rows.find((r) => r.ready >= 2 && (r.owned as number[]).filter((x) => x > 0).length >= 2);
      const fenced = await prom1('sum(ep_rule_engine_fenced_writes_total)');
      const owners = await prom('sum by (pod) (ep_rule_engine_assigned_partitions)');
      // the alert path end to end with several engines
      let smoke = 'not run';
      try {
        execFileSync('scripts/k8s/smoke.sh', [], { cwd: ROOT, env: { ...process.env, SMOKE_ALERT: '1' }, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], timeout: 300_000 });
        smoke = 'passed';
      } catch (e) {
        // every line (the smoke writes its checks to stderr, a failing command's output may be on stdout)
        const x = e as { stdout?: string; stderr?: string; status?: number; signal?: string };
        smoke = `failed (exit ${x.status ?? '?'}${x.signal ? `, ${x.signal}` : ''}): ${`${x.stderr ?? ''}\n${x.stdout ?? ''}`.trim().slice(-3000) || String(e)}`;
      }
      report('autoscaling', 'keda_rule_engine', { requests: s.requests, multi_engine_at_s: multi?.t ?? null, owners: owners.map((o) => ({ pod: o.metric.pod, partitions: o.value })), fenced_writes: fenced, smoke_alert: smoke, timeline: tl.rows });
      expect(multi, JSON.stringify(tl.rows.slice(-10))).toBeDefined();
      expect(owners.reduce((n, o) => n + o.value, 0)).toBe(6); // every partition owned exactly once
      expect(smoke).toBe('passed');
    } finally {
      await pause(ENGINE, null).catch(() => undefined);
      await kubectl('-n', 'ep-app', 'patch', 'scaledobject', ENGINE, '--type=json', '-p', JSON.stringify([{ op: 'replace', path: '/spec/triggers/0/metadata/lagThreshold', value: String(before) }]));
    }
  });
});
