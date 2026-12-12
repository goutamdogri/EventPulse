// Timeline sources (Stage 7 step 11.1). Each has a pure parser (unit-tested against recorded fixtures) and a fetcher
// that tolerates the source being absent (no cluster, no Grafana): a missing source is reported, not fatal.
//
//   alert       Prometheus ALERTS{alertstate="firing"} over the window: firing and resolved times per alert. This is
//               the alert history: Alertmanager keeps only the alerts active now.
//   k8s         Kubernetes events (Warnings and the lifecycle reasons below; the API keeps them ~1 h: run the
//               timeline soon after, or --save it) plus every container's last termination (OOMKilled, Error),
//               which outlives the events
//   helm        every release's history: upgrades, rollbacks, failures
//   deploy      scripts/k8s/deploy.sh records: docs/generated/deploys.json and .run/k8s/deploy/*/deploy.json
//   rollout     make rollout-audit runs (docs/generated/rolling-deploy.json)
//   chaos       chaos runner timelines (chaos/results/*/*.json)
//   annotation  Grafana annotations (GRAFANA_URL + GRAFANA_AUTH user:password), when reachable
//   note        docs/postmortems/working-notes.md: "- 2026-12-14T10:02Z [diagnosis] what I saw"
import { execFile } from 'node:child_process';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { promisify } from 'node:util';
import type { Entry, Phase } from './timeline.ts';

export const ROOT = resolve(import.meta.dirname, '../../..');
const pexec = promisify(execFile);
const sh = async (cmd: string, args: string[]) => (await pexec(cmd, args, { cwd: ROOT, maxBuffer: 256 * 1024 * 1024 })).stdout;

// --------------------------------------------------------------------------------------------------------- alerts
type RangeSeries = { metric: Record<string, string>; values: [number, string | number][] };
const IGNORE_LABELS = new Set(['__name__', 'alertname', 'alertstate', 'severity', 'prometheus', 'job', 'instance', 'endpoint', 'container', 'service']);

/** ALERTS range series (values: [seconds, "1"]) -> a firing entry and, unless it still fires at the end, a resolved one */
export function alertEntries(series: RangeSeries[], stepS: number, windowEnd: number): Entry[] {
  const out: Entry[] = [];
  for (const s of series) {
    const name = s.metric.alertname;
    const labels = Object.entries(s.metric)
      .filter(([k]) => !IGNORE_LABELS.has(k))
      .map(([k, v]) => `${k}=${v}`)
      .join(' ');
    const detail = `severity=${s.metric.severity ?? 'none'}${labels ? ` ${labels}` : ''}`;
    const ts = s.values.map(([t]) => Number(t) * 1000).sort((a, b) => a - b);
    let start = ts[0];
    for (let i = 0; i < ts.length; i++) {
      const gap = i + 1 < ts.length && ts[i + 1] - ts[i] > stepS * 2000;
      const last = i + 1 === ts.length;
      if (gap || last) {
        out.push({ t: start, source: 'alert', what: `${name} firing`, detail });
        const end = ts[i] + stepS * 1000;
        if (!last || end <= windowEnd - stepS * 1000) out.push({ t: end, source: 'alert', what: `${name} resolved`, detail: `${detail}; fired for about ${Math.round((end - start) / 60000)} min` });
        if (!last) start = ts[i + 1];
      }
    }
  }
  return out;
}
export async function fetchAlerts(prom: string, from: number, to: number, stepS = 15): Promise<Entry[]> {
  const q = encodeURIComponent('ALERTS{alertstate="firing"}');
  const r = await fetch(`${prom}/api/v1/query_range?query=${q}&start=${from / 1000}&end=${to / 1000}&step=${stepS}`, { signal: AbortSignal.timeout(30_000) });
  const j = (await r.json()) as any;
  if (j.status !== 'success') throw new Error(j.error ?? 'query failed');
  return alertEntries(j.data.result, stepS, to);
}

// ------------------------------------------------------------------------------------------------------------ k8s
/** lifecycle reasons worth a line even when Normal (the rest of the Normal events are noise) */
export const K8S_REASONS = new Set(['Killing', 'Evicted', 'Preempting', 'ScalingReplicaSet', 'SuccessfulRescale', 'NodeNotReady', 'NodeReady', 'NodeNotSchedulable', 'NodeSchedulable', 'RegisteredNode', 'RemovingNode', 'Rebooted', 'KEDAScaleTargetActivated', 'KEDAScaleTargetDeactivated', 'SuccessfulCreate', 'SuccessfulDelete', 'Pulled']);
export function k8sEventEntries(events: { items: any[] }, all = false): Entry[] {
  return events.items
    .filter((e) => all || e.type === 'Warning' || K8S_REASONS.has(e.reason))
    .filter((e) => !(e.reason === 'Pulled' && !all))
    .map((e) => ({
      t: Date.parse(e.lastTimestamp ?? e.eventTime ?? e.firstTimestamp ?? e.metadata.creationTimestamp),
      source: 'k8s' as const,
      what: `${e.type === 'Warning' ? 'Warning ' : ''}${e.reason} ${e.involvedObject.kind}/${e.metadata.namespace ? `${e.metadata.namespace}/` : ''}${e.involvedObject.name}${(e.count ?? 1) > 1 ? ` (x${e.count})` : ''}`,
      detail: String(e.message ?? ''),
    }))
    .filter((e) => !Number.isNaN(e.t));
}
/** every container's last termination (kept on the pod after the events expire) */
export function terminationEntries(pods: { items: any[] }): Entry[] {
  const out: Entry[] = [];
  for (const p of pods.items) {
    for (const c of [...(p.status?.containerStatuses ?? []), ...(p.status?.initContainerStatuses ?? [])]) {
      const t = c.lastState?.terminated;
      if (!t?.finishedAt || t.reason === 'Completed') continue;
      out.push({ t: Date.parse(t.finishedAt), source: 'k8s', what: `${t.reason ?? 'Terminated'} ${p.metadata.namespace}/${p.metadata.name} ${c.name}`, detail: `exit ${t.exitCode}; restarts ${c.restartCount}` });
    }
  }
  return out;
}
export async function fetchK8s(ctx: string, all: boolean): Promise<Entry[]> {
  const ev = JSON.parse(await sh('kubectl', ['--context', ctx, 'get', 'events', '-A', '-o', 'json']));
  const pods = JSON.parse(await sh('kubectl', ['--context', ctx, 'get', 'pods', '-A', '-o', 'json']));
  return [...k8sEventEntries(ev, all), ...terminationEntries(pods)];
}

// ----------------------------------------------------------------------------------------------------------- helm
export function helmEntries(ns: string, release: string, history: any[]): Entry[] {
  return history.map((h) => ({
    t: Date.parse(h.updated),
    source: 'helm' as const,
    what: `${/^Rollback/i.test(h.description ?? '') ? 'rollback' : h.revision === 1 ? 'install' : 'upgrade'} ${ns}/${release} r${h.revision} (${h.status})`,
    detail: `${h.chart ?? ''}${h.app_version ? ` app ${h.app_version}` : ''}${h.description ? `; ${h.description}` : ''}`,
  }));
}
export async function fetchHelm(ctx: string): Promise<Entry[]> {
  const list = JSON.parse(await sh('helm', ['--kube-context', ctx, 'list', '-A', '-a', '-o', 'json']));
  const out: Entry[] = [];
  for (const r of list) {
    const h = JSON.parse(await sh('helm', ['--kube-context', ctx, 'history', r.name, '-n', r.namespace, '--max', '30', '-o', 'json']));
    out.push(...helmEntries(r.namespace, r.name, h));
  }
  return out;
}

// ------------------------------------------------------------------------------------------------- local records
/** a scripts/k8s/deploy.sh record: the start, the detection, the end (with the rollback when there was one) */
export function deployEntries(d: any): Entry[] {
  const at = Date.parse(d.at);
  if (Number.isNaN(at)) return [];
  const out: Entry[] = [{ t: at, source: 'deploy', what: `deploy ${d.version} to ${d.env} started`, detail: `previous ${d.previous ?? 'none'}${d.set_image ? `; image ${d.set_image}` : ''}` }];
  if (d.detected?.seconds_after_upgrade_start != null) out.push({ t: at + d.detected.seconds_after_upgrade_start * 1000, source: 'deploy', what: `deploy ${d.version}: problem detected`, detail: d.detected.reason });
  if (typeof d.total_s === 'number') out.push({ t: at + d.total_s * 1000, source: 'deploy', what: `deploy ${d.version}: ${d.result}`, detail: `${d.failure ?? ''}${d.rollback_s != null ? `; rolled back in ${d.rollback_s} s` : ''}`.replace(/^; /, '') });
  return out;
}
export function rolloutEntries(file: any): Entry[] {
  return (file.runs ?? []).map((r: any) => ({
    t: Date.parse(r.at),
    source: 'rollout' as const,
    what: `rollout-audit ${r.component} ${r.action}: ${r.verdict?.clean ? 'clean' : 'NOT CLEAN'}`,
    detail: (r.verdict?.failures ?? []).join('; '),
  }));
}
const CHAOS_PHASE: Record<string, Phase> = { revert: 'mitigation', abort: 'mitigation', recovered: 'resolution' };
export function chaosEntries(r: any): Entry[] {
  return (r.timeline ?? []).map((e: any) => ({ t: e.t, source: 'chaos' as const, what: `${r.experiment}: ${e.kind}`, detail: e.detail, phase: CHAOS_PHASE[e.kind] }));
}
const NOTE = /^ {0,3}[-*]\s+(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2})?(?:Z|[+-]\d{2}:?\d{2})?)\s+(?:\[(detection|diagnosis|mitigation|resolution)\]\s*)?(.+)$/;
/** "- 2026-12-14T10:02Z [diagnosis] text": times without a zone are UTC */
export function noteEntries(md: string): Entry[] {
  const out: Entry[] = [];
  for (const line of md.split('\n')) {
    const m = NOTE.exec(line);
    if (!m) continue;
    const ts = m[1].replace(' ', 'T');
    const t = Date.parse(/Z|[+-]\d{2}:?\d{2}$/.test(ts) ? ts : `${ts}Z`);
    if (!Number.isNaN(t)) out.push({ t, source: 'note', what: m[3].trim(), phase: (m[2] as Phase) ?? undefined });
  }
  return out;
}
const readJson = (f: string) => JSON.parse(readFileSync(f, 'utf8'));
export function localEntries(notesFile: string): { entries: Entry[]; found: string[] } {
  const found: string[] = [];
  const entries: Entry[] = [];
  const f = (p: string) => resolve(ROOT, p);
  if (existsSync(f('docs/generated/deploys.json'))) {
    for (const d of readJson(f('docs/generated/deploys.json')).deploys ?? []) entries.push(...deployEntries(d));
    found.push('docs/generated/deploys.json');
  }
  if (existsSync(f('.run/k8s/deploy'))) {
    for (const d of readdirSync(f('.run/k8s/deploy'))) if (existsSync(f(`.run/k8s/deploy/${d}/deploy.json`))) entries.push(...deployEntries(readJson(f(`.run/k8s/deploy/${d}/deploy.json`))));
    found.push('.run/k8s/deploy');
  }
  if (existsSync(f('docs/generated/rolling-deploy.json'))) {
    entries.push(...rolloutEntries(readJson(f('docs/generated/rolling-deploy.json'))));
    found.push('docs/generated/rolling-deploy.json');
  }
  if (existsSync(f('chaos/results'))) {
    for (const d of readdirSync(f('chaos/results'), { withFileTypes: true }).filter((x) => x.isDirectory()))
      for (const r of readdirSync(f(`chaos/results/${d.name}`)).filter((x) => x.endsWith('.json'))) entries.push(...chaosEntries(readJson(f(`chaos/results/${d.name}/${r}`))));
    found.push('chaos/results');
  }
  if (existsSync(resolve(ROOT, notesFile))) {
    entries.push(...noteEntries(readFileSync(resolve(ROOT, notesFile), 'utf8')));
    found.push(notesFile);
  }
  return { entries, found };
}

// ---------------------------------------------------------------------------------------------------- annotations
export function annotationEntries(list: any[]): Entry[] {
  return list.map((a) => ({ t: a.time, source: 'annotation' as const, what: a.text, detail: (a.tags ?? []).join(', ') }));
}
export async function fetchAnnotations(url: string, auth: string | undefined, from: number, to: number): Promise<Entry[]> {
  const r = await fetch(`${url}/api/annotations?from=${from}&to=${to}&limit=500`, { headers: auth ? { authorization: `Basic ${Buffer.from(auth).toString('base64')}` } : {}, signal: AbortSignal.timeout(10_000) });
  if (!r.ok) throw new Error(`grafana ${r.status}`);
  return annotationEntries((await r.json()) as any[]);
}
