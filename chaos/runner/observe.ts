// Prometheus and Alertmanager for the runner: instant and range queries, the alerts Alertmanager holds. Reached at
// PROM_URL / ALERTMANAGER_URL (local host ports) or through a port-forward (the cloud).
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parse } from 'yaml';
import { ROOT } from '../injectors/kube.ts';
import type { AlertSeen } from './evaluate.ts';

export class Prom {
  readonly url: string;
  constructor(url: string) {
    this.url = url;
  }
  async query(q: string, at?: number): Promise<{ metric: Record<string, string>; value: number }[]> {
    const r = await fetch(`${this.url}/api/v1/query?query=${encodeURIComponent(q)}${at ? `&time=${at / 1000}` : ''}`, { signal: AbortSignal.timeout(10_000) });
    const j = (await r.json()) as any;
    if (j.status !== 'success') throw new Error(`prometheus: ${j.error ?? JSON.stringify(j).slice(0, 200)}`);
    return j.data.result.map((x: any) => ({ metric: x.metric, value: Number(x.value[1]) }));
  }
  /** the first series' value; null when there is none */
  async scalar(q: string): Promise<number | null> {
    return (await this.query(q))[0]?.value ?? null;
  }
  async range(q: string, from: number, to: number, stepS = 15): Promise<{ metric: Record<string, string>; values: [number, number][] }[]> {
    const r = await fetch(`${this.url}/api/v1/query_range?query=${encodeURIComponent(q)}&start=${from / 1000}&end=${to / 1000}&step=${stepS}`, { signal: AbortSignal.timeout(30_000) });
    const j = (await r.json()) as any;
    if (j.status !== 'success') throw new Error(`prometheus: ${j.error ?? ''}`);
    return j.data.result.map((x: any) => ({ metric: x.metric, values: x.values.map(([t, v]: [number, string]) => [t * 1000, Number(v)]) }));
  }
}

export async function alertmanagerAlerts(url: string): Promise<AlertSeen[]> {
  const r = await fetch(`${url}/api/v2/alerts?active=true&silenced=true&inhibited=true`, { signal: AbortSignal.timeout(10_000) });
  const j = (await r.json()) as any[];
  return j.map((a) => ({ name: a.labels.alertname, severity: a.labels.severity ?? 'none', startsAt: Date.parse(a.startsAt), endsAt: a.endsAt ? Date.parse(a.endsAt) : undefined }));
}

/** the record: names -> PromQL (an experiment's `record:` list; objects carry their own) */
export const RECORD: Record<string, string> = {
  error_rate: 'slo:sli_error:ratio_rate5m',
  p99: 'histogram_quantile(0.99, sum by (le, service) (rate(http_server_request_duration_seconds_bucket{service=~"ingest-api|query-api"}[1m])))',
  lag: 'sum by (consumergroup) (kafka_consumergroup_lag)',
  restarts: 'sum by (namespace, pod) (increase(kube_pod_container_status_restarts_total{namespace=~"ep-.*"}[1m])) > 0',
  alerts_fired: 'count by (alertname, severity) (ALERTS{alertstate="firing"})',
  throttling: 'sum by (pod) (rate(container_cpu_cfs_throttled_periods_total{namespace="ep-app"}[1m])) / sum by (pod) (rate(container_cpu_cfs_periods_total{namespace="ep-app"}[1m]))',
  oom_kills: 'sum by (namespace, pod) (kube_pod_container_status_last_terminated_reason{reason="OOMKilled",namespace=~"ep-.*"})',
  replicas: 'sum by (namespace, deployment) (kube_deployment_status_replicas_available{namespace=~"ep-.*"})',
  rebalances: 'sum by (service) (increase(ep_consumer_rebalances_total[1m]))',
  prom_series: 'prometheus_tsdb_head_series',
  memory: 'sum by (namespace, pod) (container_memory_working_set_bytes{namespace=~"ep-.*",container!=""})',
  in_flight: 'sum by (service) (http_server_requests_in_flight)',
  disk_free: 'min by (namespace, persistentvolumeclaim) (kubelet_volume_stats_available_bytes / kubelet_volume_stats_capacity_bytes)',
};

/** deploy/observability/slo.yaml: an SLO's selectors, target and window (for the budget a run consumed) */
export function slo(name: string): { good: string; total: string; target: number; windowS: number } {
  const doc = parse(readFileSync(resolve(ROOT, 'deploy/observability/slo.yaml'), 'utf8'));
  const s = doc.slos.find((x: any) => x.name === name);
  if (!s) throw new Error(`no SLO ${name} in deploy/observability/slo.yaml`);
  const w = String(s.window ?? doc.defaults.window);
  const windowS = Number(w.slice(0, -1)) * { d: 86400, h: 3600, m: 60 }[w.slice(-1) as 'd' | 'h' | 'm'];
  return { good: s.sli.good, total: s.sli.total, target: s.target, windowS };
}
/** the error ratio of an SLO over the last `runS` seconds, evaluated at `at` */
export const errorRatioQuery = (s: { good: string; total: string }, runS: number) =>
  `1 - (sum(increase(${s.good}[${Math.max(60, Math.round(runS))}s])) or vector(0)) / sum(increase(${s.total}[${Math.max(60, Math.round(runS))}s]))`;
