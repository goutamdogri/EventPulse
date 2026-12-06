// S7-F8 (step 2c): every Stage 7 dashboard panel returns data against the running stack, through Grafana's own query
// API (so the provisioned datasource and the PromQL are both proven), after a load of a minute or more. A panel that
// cannot have data yet carries ep.expect (k8s, step-4a, step-5, step-6b, notifier) and is skipped with that reason.
// Needs make up (the pipeline) and Grafana on :3000 (GRAFANA_AUTH, default admin:admin).
import { randomUUID } from 'node:crypto';
import { readFileSync, readdirSync } from 'node:fs';
import { resolve } from 'node:path';
import { parse } from 'dotenv';
import { REPO, sleep } from '../../lifecycle/src/procs.js';

const DIR = resolve(REPO, 'deploy/observability/dashboards/stage-7');
const GRAFANA = process.env.GRAFANA_URL ?? 'http://localhost:3000';
const AUTH = `Basic ${Buffer.from(process.env.GRAFANA_AUTH ?? 'admin:admin').toString('base64')}`;
const REASONS = new Set(['k8s', 'step-4a', 'step-5', 'step-6b', 'step-7b', 'notifier']);

interface Panel {
  type: string;
  title: string;
  ep?: { expect: string };
  targets?: Array<{ expr: string; refId: string }>;
}
const dashboards = readdirSync(DIR).filter((f) => f.endsWith('.json')).map((f) => ({ file: f, d: JSON.parse(readFileSync(resolve(DIR, f), 'utf8')) as { title: string; panels: Panel[] } }));

/** Grafana's /api/ds/query for one PromQL over the last 5 minutes: number of series with at least one value. */
async function seriesWithData(expr: string): Promise<number> {
  const now = Date.now();
  const r = await fetch(`${GRAFANA}/api/ds/query`, {
    method: 'POST',
    headers: { authorization: AUTH, 'content-type': 'application/json' },
    body: JSON.stringify({ from: String(now - 5 * 60_000), to: String(now), queries: [{ refId: 'A', datasource: { type: 'prometheus', uid: 'prometheus' }, expr, range: true, intervalMs: 15_000, maxDataPoints: 100 }] }),
  });
  if (!r.ok) throw new Error(`grafana ${r.status}: ${await r.text()}`);
  const body = (await r.json()) as { results: { A: { frames?: Array<{ data?: { values?: unknown[][] } }>; error?: string } } };
  if (body.results.A.error) throw new Error(`query error: ${body.results.A.error} (${expr})`);
  return (body.results.A.frames ?? []).filter((f) => (f.data?.values?.[1]?.length ?? 0) > 0).length;
}

const substitute = (expr: string) => expr.replace(/\$(service|group)\b/g, '.+').replace(/\$__rate_interval/g, '1m');

describe('Stage 7 dashboards (S7-F8)', () => {
  beforeAll(async () => {
    // a minute of mixed traffic: accepted and rejected events (RED, Kafka, sinks, processor), reads on every service
    const key = parse(readFileSync(resolve(REPO, 'services/ingest-api/.env'))).API_KEYS.split(',')[0].split(':')[0];
    const until = Date.now() + 70_000;
    while (Date.now() < until) {
      await Promise.all(
        Array.from({ length: 20 }, (_, i) =>
          fetch('http://localhost:8000/v1/events', { method: 'POST', headers: { authorization: `Bearer ${i % 10 === 0 ? 'wrong' : key}`, 'content-type': 'application/json' }, body: JSON.stringify({ event_id: randomUUID(), type: 'dash.load', occurred_at: new Date().toISOString(), schema_version: 1, payload: { v: i } }) }).catch(() => undefined),
        ),
      );
      await Promise.all([8020, 8021, 8030, 8040, 8050, 8110].map((p) => fetch(`http://localhost:${p}/debug/stats`).catch(() => undefined)));
      await sleep(250);
    }
    await sleep(20_000); // two scrapes after the load
  }, 180_000);

  it('[S7-F8.dashboards] every panel returns data, or says which step or platform brings it', async () => {
    const empty: string[] = [];
    const skipped: string[] = [];
    let checked = 0;
    for (const { file, d } of dashboards) {
      for (const p of d.panels) {
        if (p.type === 'row') continue;
        if (p.ep) {
          expect(REASONS.has(p.ep.expect), `${file} "${p.title}": unknown reason ${p.ep.expect}`).toBe(true);
          skipped.push(`${file} "${p.title}" (${p.ep.expect})`);
          continue;
        }
        checked++;
        const counts = await Promise.all((p.targets ?? []).map((t) => seriesWithData(substitute(t.expr))));
        if (!counts.some((n) => n > 0)) empty.push(`${file} "${p.title}"`);
      }
    }
    process.stderr.write(`[dashboards] ${dashboards.length} dashboards, ${checked} panels checked, ${skipped.length} skipped until their step or Kubernetes\n`);
    expect(empty, `panels with no data:\n${empty.join('\n')}`).toEqual([]);
    expect(dashboards.map((x) => x.file).sort()).toEqual(['autoscaling.json', 'consumers.json', 'data-plane.json', 'envoy.json', 'pipeline-overview.json', 'resources-use.json', 'service-red.json', 'slo.json']);
  });

  it('[S7-F8.dashboards-provisioned] Grafana serves every Stage 7 dashboard from the provisioned folder', async () => {
    const r = await fetch(`${GRAFANA}/api/search?tag=stage-7`, { headers: { authorization: AUTH } });
    const titles = ((await r.json()) as Array<{ title: string }>).map((x) => x.title);
    for (const { d } of dashboards) expect(titles).toContain(d.title);
  });
});
