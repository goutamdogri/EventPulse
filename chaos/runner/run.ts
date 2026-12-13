// One experiment run (Stage 7 step 10.2):
//   preflight   allowed context, environment, blast radius; the lock; Prometheus / Alertmanager reachable; the steady
//               state holds for CHAOS_PREFLIGHT_S (120) in a row (else the run does not start)
//   load        a run-scoped tenant and k6 through the edge at load.rate (the same as make rollout-audit), long
//               enough to cover the run and the recovery
//   run         every 5 s: steady-state checks, abort conditions, Alertmanager's alerts; each fault at its `at`
//               (its revert registered first, kept in the lock); a fault with `duration` reverted when it ends
//   revert      every remaining fault, last first: at the end, on an abort, on Ctrl-C / SIGTERM, on a crash
//   recovery    polling until the steady state holds for the recovery window, or recover_within x 1.5 has passed
//   record      the audit (every 202 in ClickHouse), error budget consumed, MTTD, MTTR, series snapshots, k8s
//               events, notes -> chaos/results/<id>/<run>.json, then docs/chaos-report.md regenerated
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { ch, k6Phase, loadTenant, reach } from '../../tools/rollout-audit/src/cluster.ts';
import { INJECTORS } from '../injectors/registry.ts';
import { kjson, ROOT, sleep } from '../injectors/kube.ts';
import type { Ctx, Undo } from '../injectors/types.ts';
import { undo } from '../injectors/undo.ts';
import { AbortTracker, type AlertSeen, type Audit, budgetConsumed, failing, mttd, mttr, type Sample, steadyOk, verdict } from './evaluate.ts';
import { CHAOS, type Experiment, lengthS, seconds } from './experiment.ts';
import * as lock from './lock.ts';
import { alertmanagerAlerts, errorRatioQuery, Prom, RECORD, slo } from './observe.ts';
import type { RunResult, TimelineEvent } from './report.ts';
import { envOf, preflightErrors } from './safety.ts';

const POLL_MS = 5000;
const num = (k: string, d: number) => (process.env[k] ? Number(process.env[k]) : d);

export interface RunOptions {
  kubeContext: string;
  dryRun?: boolean;
}

export function runId(e: Experiment, now = new Date()): string {
  return `${now.toISOString().slice(0, 19).replace(/[-:]/g, '').replace('T', '-')}-${e.id}`.slice(0, 63).toLowerCase();
}

export async function runExperiment(e: Experiment, o: RunOptions): Promise<RunResult | null> {
  const errs = preflightErrors(e, o.kubeContext);
  if (errs.length) throw new Error(`refused:\n  ${errs.join('\n  ')}`);
  const run = runId(e);
  const env = envOf(o.kubeContext);
  const len = lengthS(e);
  const windowS = seconds(e.expect.recover_window ?? '60s');
  const plan = [...e.inject].sort((a, b) => seconds(a.at) - seconds(b.at));
  if (o.dryRun) {
    console.log(JSON.stringify({ run, env, context: o.kubeContext, length_s: len, steady_state: e.steady_state, load: e.load ?? null, inject: plan.map((i) => ({ ...i, scope: INJECTORS[i.action].scope(i) })), abort: e.abort, expect: e.expect }, null, 2));
    return null;
  }

  const log = (m: string) => process.stderr.write(`[chaos ${e.id}] ${m}\n`);
  const timeline: TimelineEvent[] = [];
  const ev = (kind: TimelineEvent['kind'], detail: string) => {
    timeline.push({ t: Date.now(), kind, detail });
    log(`${kind}: ${detail}`);
  };
  const dir = resolve(ROOT, '.run/chaos', run);
  mkdirSync(dir, { recursive: true });
  const stops: (() => void)[] = [];
  // one group of reverts per injection (registered in order); reverted last group first, each group last first
  const groups: { undos: Undo[]; revertAt: number | null }[] = [];
  const failed: Undo[] = [];
  const pending = () => [...failed, ...groups.flatMap((g) => g.undos)];
  let revertsOk = true;
  let interrupted: string | null = null;
  const onSignal = (sig: string) => () => {
    interrupted = `${sig} (operator)`;
    log(`${sig}: stopping, reverting every fault`);
  };
  process.on('SIGINT', onSignal('SIGINT'));
  process.on('SIGTERM', onSignal('SIGTERM'));

  /** revert one group, last first; a failed revert stays in the lock (chaos revert-all) and the others still run */
  const revertGroup = async (g: { undos: Undo[] }, why: string) => {
    while (g.undos.length) {
      const u = g.undos.pop()!;
      try {
        ev('revert', `${await undo(o.kubeContext, u)} [${why}]`);
      } catch (err) {
        revertsOk = false;
        failed.push(u);
        ev('revert-failed', `${u.kind}: ${(err as Error).message.slice(0, 300)}`);
      }
      await lock.saveUndos(o.kubeContext, pending()).catch(() => {});
    }
  };
  const revertAll = async (why: string) => {
    for (const g of [...groups].reverse()) await revertGroup(g, why);
  };

  await lock.acquire(o.kubeContext, run, e.id);
  let startedAt = Date.now();
  try {
    const prom = new Prom(await reach(process.env.PROM_URL ?? 'http://localhost:19090', 'kps-prometheus', 'ep-observability', 19591, 9090, '/-/ready', stops));
    const am = await reach(process.env.ALERTMANAGER_URL ?? 'http://localhost:19093', 'kps-alertmanager', 'ep-observability', 19594, 9093, '/-/ready', stops);
    const blindOk = e.inject.some((i) => i.action === 'stop-component' && i.component === 'prometheus');
    const samples: Sample[] = [];
    const seen = new Map<string, AlertSeen>();
    const poll = async (): Promise<Sample> => {
      const s: Sample = { t: Date.now(), steady: {}, abort: [] };
      for (const c of e.steady_state) s.steady[c.name] = await prom.scalar(c.promql).catch(() => null);
      for (const a of e.abort) s.abort.push(await prom.query(a.promql).then((r) => r.length > 0).catch(() => null));
      for (const a of await alertmanagerAlerts(am).catch(() => [] as AlertSeen[])) {
        const k = `${a.name}@${a.startsAt}`;
        if (!seen.has(k)) {
          seen.set(k, a);
          if (a.startsAt >= startedAt) ev('alert', `${a.name} (${a.severity}) firing since ${new Date(a.startsAt).toISOString()}`);
        }
      }
      samples.push(s);
      return s;
    };

    // preflight: the steady state holds for CHAOS_PREFLIGHT_S in a row
    const need = num('CHAOS_PREFLIGHT_S', 120) * 1000;
    const giveUp = Date.now() + Math.max(need * 3, 600_000);
    let holding = 0;
    log(`preflight: the steady state must hold ${need / 1000} s`);
    while (holding < need) {
      if (interrupted || Date.now() > giveUp) throw new Error(interrupted ?? `the steady state did not hold ${need / 1000} s in a row: not starting (${failing(e.steady_state, samples[samples.length - 1]).join(', ')})`);
      const s = await poll();
      holding = steadyOk(e.steady_state, s) ? holding + POLL_MS : 0;
      if (holding < need) await sleep(POLL_MS);
    }
    ev('steady', 'the steady state held through the preflight');
    samples.length = 0;

    // load
    let tenant: string | null = null;
    let k6: ReturnType<typeof k6Phase> | null = null;
    if (e.load) {
      const edge = await reach(process.env.EDGE_URL ?? 'http://localhost:18080', 'envoy', 'ep-app', 18581, 8080, '/ready', stops);
      const t = await loadTenant(edge, 'chaos', e.load.rate);
      tenant = t.tenant;
      k6 = k6Phase(dir, 'load', edge, t.key, e.load.rate, len + seconds(e.expect.recover_within) * 2 + windowS);
      ev('load-start', `${e.load.rate}/s through ${edge}, tenant ${tenant}`);
    }
    startedAt = Date.now();
    const t0 = startedAt;

    // the run
    const tracker = new AbortTracker(e.abort);
    let next = 0;
    let aborted: string | null = null;
    let injectAt: number | null = null;
    let blind = 0;
    while (Date.now() < t0 + len * 1000 && !aborted && !interrupted) {
      while (next < plan.length && Date.now() >= t0 + seconds(plan[next].at) * 1000) {
        const i = plan[next];
        const { at: _a, action: _b, duration: _c, ...params } = i;
        const ctx: Ctx = { run, kubeContext: o.kubeContext, env, deadlineS: len + 300, log, seq: next * 10 };
        const g = { undos: [] as Undo[], revertAt: null as number | null };
        groups.push(g);
        try {
          const what = await INJECTORS[i.action].apply(ctx, params, async (u) => {
            g.undos.push(u);
            await lock.saveUndos(o.kubeContext, pending());
          });
          injectAt ??= Date.now();
          ev('inject', `${i.action}: ${what}`);
          if (i.duration) g.revertAt = Date.now() + seconds(i.duration) * 1000;
        } catch (err) {
          ev('inject-failed', `${i.action}: ${(err as Error).message.slice(0, 400)}`);
          aborted = `injection ${i.action} failed`;
        }
        next++;
      }
      // faults with a duration: reverted when it is over
      for (const g of groups) if (g.revertAt !== null && g.revertAt <= Date.now() && g.undos.length) await revertGroup(g, 'duration over');
      const s = await poll();
      const hit = tracker.update(s);
      if (hit >= 0) aborted = `abort condition ${e.abort[hit].name ?? e.abort[hit].promql} held${e.abort[hit].for ? ` for ${e.abort[hit].for}` : ''}`;
      blind = s.abort.length && s.abort.every((x) => x === null) ? blind + 1 : 0;
      if (!blindOk && blind >= 12) aborted = 'Prometheus unreachable for 60 s: running blind';
      if (!aborted) await sleep(POLL_MS);
    }
    if (aborted) ev('abort', aborted);
    await revertAll(interrupted ?? aborted ?? 'end of the run');

    // recovery
    const recoverUntil = Date.now() + (seconds(e.expect.recover_within) * 1.5 + windowS) * 1000;
    let rec = mttr(samples, e.steady_state, injectAt ?? t0, windowS);
    while (!interrupted && Date.now() < recoverUntil) {
      await poll();
      rec = mttr(samples, e.steady_state, injectAt ?? t0, windowS);
      if (rec.s !== null && samples[samples.length - 1].t - (rec.recoveredAt ?? 0) >= windowS * 1000) break;
      await sleep(POLL_MS);
    }
    if (rec.s !== null) ev('recovered', `steady state held ${windowS} s from ${new Date(rec.recoveredAt!).toISOString()}`);
    k6?.stop();
    const k6Sum = k6 ? await k6.done.catch(() => null) : null;

    // audit: every acknowledged event of the run's tenant in ClickHouse
    let audit: Audit | null = null;
    if (tenant && k6Sum) {
      const accepted = k6Sum.by_status['202'] ?? 0;
      const q = `FROM events_raw WHERE tenant_id = '${tenant}' AND type = 'autoscaling.load'`;
      const until = Date.now() + num('DRAIN_TIMEOUT_S', 300) * 1000;
      let stored = 0;
      while (Date.now() < until) {
        stored = Number(await ch(`SELECT uniqExact(event_id) ${q}`).catch(() => '0'));
        if (stored >= accepted) break;
        await sleep(POLL_MS);
      }
      const rows = Number(await ch(`SELECT count() ${q}`).catch(() => '0'));
      audit = { accepted, stored, lost: Math.max(0, accepted - stored), duplicates: Math.max(0, rows - stored), drained: stored >= accepted };
    }

    // error budget, series, events, notes
    const end = Date.now();
    const runS = (end - t0) / 1000;
    const budget: Record<string, number | null> = {};
    for (const name of e.slos ?? ['ingest-availability']) {
      const s = slo(name);
      budget[name] = budgetConsumed(await prom.scalar(errorRatioQuery(s, runS)).catch(() => null), runS, s.target, s.windowS);
    }
    const series: Record<string, [number, number][]> = {};
    for (const r of new Set(['error_rate', 'alerts_fired', ...(e.record ?? []).map((x) => (typeof x === 'string' ? x : JSON.stringify(x)))])) {
      const item = r.startsWith('{') ? (JSON.parse(r) as { name: string; promql: string }) : { name: r, promql: RECORD[r] };
      for (const x of await prom.range(item.promql, t0 - 60_000, end).catch(() => [])) series[`${item.name}${JSON.stringify(x.metric)}`] = x.values;
    }
    const nsSet = new Set(e.blast_radius.namespaces);
    const k8sEvents = ((await kjson(o.kubeContext, 'get', 'events', '-A').catch(() => ({ items: [] }))).items as any[])
      .map((x) => ({ t: x.lastTimestamp ?? x.eventTime ?? x.metadata.creationTimestamp, ns: x.metadata.namespace, object: `${x.involvedObject.kind}/${x.involvedObject.name}`, reason: x.reason, message: String(x.message ?? '').slice(0, 300) }))
      .filter((x) => Date.parse(x.t) >= t0 - 60_000 && (nsSet.has(x.ns) || x.object.startsWith('Node/') || e.blast_radius.cluster_wide))
      .slice(0, 1000);
    const notes = (await lock.read(o.kubeContext))?.notes ?? [];
    for (const n of notes) timeline.push({ t: n.t, kind: n.human ? 'human' : 'note', detail: n.text });
    timeline.push({ t: end, kind: 'end', detail: interrupted ?? aborted ?? 'completed' });
    timeline.sort((a, b) => a.t - b.t);

    const alerts = [...seen.values()];
    const d = mttd(injectAt ?? t0, alerts, e.expect.alerts);
    const result: RunResult = {
      run,
      experiment: e.id,
      title: e.title,
      env,
      context: o.kubeContext,
      started_at: new Date(t0).toISOString(),
      ended_at: new Date(end).toISOString(),
      hypothesis: e.hypothesis.trim(),
      verdict: verdict(e, { aborted: interrupted ?? aborted, mttdS: d.s, mttrS: rec.s, alerts, injectAt: injectAt ?? t0, audit }),
      inject_at: injectAt ? new Date(injectAt).toISOString() : null,
      mttd_s: d.s,
      detected_by: d.by,
      mttr_s: rec.s,
      impact: rec.impact,
      budget,
      audit,
      human_action: notes.filter((n) => n.human).map((n) => n.text),
      notes: notes.filter((n) => !n.human).map((n) => n.text),
      timeline,
      alerts,
      samples,
      series,
      k8s_events: k8sEvents,
      reverts_ok: revertsOk,
    };
    const out = resolve(CHAOS, 'results', e.id);
    mkdirSync(out, { recursive: true });
    writeFileSync(resolve(out, `${run}.json`), `${JSON.stringify(result, null, 1)}\n`);
    return result;
  } catch (err) {
    await revertAll(`error: ${(err as Error).message.slice(0, 120)}`);
    throw err;
  } finally {
    for (const s of stops) s();
    if (revertsOk && failed.length === 0) await lock.release(o.kubeContext).catch(() => {});
    else log('SOME REVERTS FAILED: the lock keeps them; fix the cause, then: make chaos-revert-all');
    process.removeAllListeners('SIGINT');
    process.removeAllListeners('SIGTERM');
  }
}
