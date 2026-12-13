// S7-F9 (steps 4a / 4b) live, against make up (compose): the SLIs have data, the canary proves no acknowledged event
// is lost, a burn-rate page travels Prometheus -> Alertmanager -> the pager receiver (webhook-sim /alerts/page), the
// data-plane inhibition holds the SLO pages back, and the deadman alarms when Alertmanager stops (and resolves when it
// returns). Report: docs/generated/alerting.json.
//
// The page uses the SLO TEST PROFILE (tools/slo-gen --profile test: every window / 60, names slo_test:, label
// profile=test), written next to the production rules for the duration of the test: a 1 h window becomes 1 minute, so
// the page fires in about a minute of injected errors instead of an hour. The errors are real 500s from a second
// ingest-api (:8001, scraped by Prometheus like :8000) with the fault injector armed (FAULT_ERRORS).
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, unlinkSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { constantLoad } from '../../lifecycle/src/load.js';
import { REPO, sleep, spawnSvc, waitFor } from '../../lifecycle/src/procs.js';

const PROM = 'http://localhost:9090';
const AM = 'http://localhost:9093';
const SIM = 'http://localhost:8090';
const CANARY = 'http://localhost:8140'; // make up's process mode (8120/8121 are the realtime gateways)
const DEADMAN = 'http://localhost:8141';
const TEST_RULES = resolve(REPO, 'deploy/observability/rules/zz-slo-test-profile.yml');
const report: Record<string, unknown> = {};

async function prom(q: string): Promise<Array<{ metric: Record<string, string>; value: [number, string] }>> {
  const r = await fetch(`${PROM}/api/v1/query?query=${encodeURIComponent(q)}`);
  return ((await r.json()) as any).data?.result ?? [];
}
const one = async (q: string) => Number((await prom(q))[0]?.value[1] ?? NaN);
async function received(path: string): Promise<Array<{ at: string; body: any }>> {
  return ((await (await fetch(`${SIM}/_received?path=${encodeURIComponent(path)}`)).json()) as any).deliveries ?? [];
}
const alertsIn = (ds: Array<{ body: any }>) => ds.flatMap((d) => (d.body?.alerts ?? []).map((a: any) => ({ status: a.status as string, ...a.labels })));
const reload = () => fetch(`${PROM}/-/reload`, { method: 'POST' });

beforeAll(async () => {
  for (const [name, url] of [['Prometheus', `${PROM}/-/ready`], ['Alertmanager', `${AM}/-/ready`], ['webhook-sim', `${SIM}/_health`], ['canary', `${CANARY}/readyz`], ['deadman', `${DEADMAN}/readyz`]]) {
    const ok = await fetch(url).then((r) => r.ok).catch(() => false);
    if (!ok) throw new Error(`${name} is not up (${url}): make up (and docker compose -f infra/compose/docker-compose.yml up -d for Alertmanager)`);
  }
});

afterAll(async () => {
  if (existsSync(TEST_RULES)) {
    unlinkSync(TEST_RULES);
    await reload();
  }
  const f = resolve(REPO, 'docs/generated/alerting.json');
  mkdirSync(resolve(f, '..'), { recursive: true });
  writeFileSync(f, `${JSON.stringify({ ...report, measured_at: new Date().toISOString() }, null, 2)}\n`);
});

describe('alerting (S7-F9)', () => {
  it('[S7-F9.sli-data] every SLI of the running pipeline has data; the canary verifies events and loses none', async () => {
    const totals = Object.fromEntries((await prom('slo:sli_total:rate5m')).map((s) => [s.metric.slo, Number(s.value[1])]));
    // the notifier runs only where it is configured (k8s; compose: services/notifier/.env): its SLI is checked when present
    for (const slo of ['ingest-availability', 'ingest-latency', 'freshness']) expect(totals[slo], `${slo} has valid events over 5m`).toBeGreaterThan(0);
    await waitFor(async () => (await one('sum(ep_canary_verified_total)')) > 0, 120_000, () => 'the canary verified an event in ClickHouse');
    const lost = await one('sum(ep_canary_lost_total)');
    expect(lost).toBe(0);
    const vis = await one('histogram_quantile(0.99, sum by (le) (rate(ep_canary_visibility_seconds_bucket[10m])))');
    report.sli = { valid_events_per_s_5m: totals, canary_verified: await one('sum(ep_canary_verified_total)'), canary_lost: lost, canary_visibility_p99_s: vis };
  });

  it('[S7-F9.page-e2e] injected 5xx burn the ingest-availability budget: the fast-burn page reaches the pager, then resolves', async () => {
    execFileSync(process.execPath, ['tools/slo-gen/src/cli.ts', 'generate', '--profile', 'test', '--out', TEST_RULES], { cwd: REPO });
    expect((await reload()).ok).toBe(true);
    await waitFor(async () => ((await (await fetch(`${PROM}/api/v1/rules?type=alert`)).json()) as any).data.groups.some((g: any) => g.name === 'slo-test-burn-rate-alerts'), 30_000, () => 'Prometheus loaded the test profile');
    await fetch(`${SIM}/_received`, { method: 'DELETE' });
    const key = `alerting-${Date.now()}`;
    const ingest = spawnSvc('ingest-api', {
      PORT: '8001',
      DEBUG_FAULTS: 'true',
      FAULT_ERRORS: 'api:before-produce=EINJECTEDx*',
      DATABASE_URL: process.env.DATABASE_URL!,
      AUTH_SOURCE: 'env',
      API_KEYS: `${key}:alerting_tenant`,
      RATE_LIMIT_ENABLED: 'false',
      IDEM_ENABLED: 'false',
      SALTING: 'false',
      LOG_LEVEL: 'warn',
    });
    const t0 = Date.now();
    let firedAt = 0;
    try {
      await waitFor(async () => (await fetch('http://127.0.0.1:8001/readyz').catch(() => null))?.ok === true, 90_000, () => `ingest-api :8001 ready\n${ingest.log.join('').slice(-1500)}`);
      const page = async () => alertsIn(await received('/alerts/page')).find((a) => a.alertname === 'ErrorBudgetFastBurn' && a.slo === 'ingest-availability' && a.profile === 'test' && a.status === 'firing');
      // load in slices until the page arrives (Prometheus evaluates every 5 s, the page's group_wait is 30 s)
      for (let i = 0; i < 16 && !(await page()); i++) {
        const out = await constantLoad({ port: 8001, apiKey: key, rate: 20, durationMs: 15_000, tenantType: 'alerting.injected' });
        expect(out.filter((o) => o.status === 500).length).toBeGreaterThan(0);
      }
      const p = await page();
      expect(p, 'a firing ErrorBudgetFastBurn{slo="ingest-availability",profile="test"} at /alerts/page').toBeTruthy();
      firedAt = Date.now();
      expect(p).toMatchObject({ severity: 'page', window: '1h/5m' });
    } finally {
      await ingest.term();
    }
    // errors stopped: the short window (5 s here) drops at once, the alert resolves in Prometheus
    await waitFor(async () => (await prom('ALERTS{alertname="ErrorBudgetFastBurn",profile="test",alertstate="firing"}')).length === 0, 180_000, () => 'the test-profile page resolved');
    report.page = { fired_after_s: Math.round((firedAt - t0) / 1000), resolved_after_errors_stopped_s: Math.round((Date.now() - firedAt) / 1000), receiver: '/alerts/page' };
    unlinkSync(TEST_RULES);
    await reload();
  });

  it('[S7-F9.inhibition] a data-plane page holds back the SLO pages it causes (Alertmanager inhibit_rules)', async () => {
    const now = new Date();
    const later = new Date(now.getTime() + 10 * 60_000).toISOString();
    const post = (endsAt: string) =>
      fetch(`${AM}/api/v2/alerts`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify([
          { labels: { alertname: 'KafkaBrokersDown', severity: 'page', cause: 'data-plane', test: 'inhibition' }, startsAt: now.toISOString(), endsAt },
          { labels: { alertname: 'ErrorBudgetFastBurn', severity: 'page', slo: 'ingest-availability', window: '1h/5m', test: 'inhibition' }, startsAt: now.toISOString(), endsAt },
        ]),
      });
    expect((await post(later)).ok).toBe(true);
    try {
      let burn: any;
      await waitFor(async () => {
        const all = (await (await fetch(`${AM}/api/v2/alerts?filter=${encodeURIComponent('test="inhibition"')}`)).json()) as any[];
        burn = all.find((a) => a.labels.alertname === 'ErrorBudgetFastBurn');
        return burn?.status?.state === 'suppressed';
      }, 30_000, () => `the burn page suppressed (got ${JSON.stringify(burn?.status)})`);
      expect(burn.status.inhibitedBy.length).toBe(1);
      report.inhibition = { target: 'ErrorBudgetFastBurn', state: burn.status.state, inhibited_by: burn.status.inhibitedBy.length };
    } finally {
      await post(new Date().toISOString()); // resolve both
    }
  });

  it('[S7-F9.deadman] Alertmanager stopped: the deadman alarms within its silence window; started again: it resolves', async () => {
    // the deadman hears the Watchdog every minute
    await waitFor(async () => ((await (await fetch(`${DEADMAN}/debug/stats`)).json()) as any).lastBeatAt !== null, 150_000, () => 'a Watchdog heartbeat at the deadman');
    await fetch(`${SIM}/_received`, { method: 'DELETE' });
    const t0 = Date.now();
    execFileSync('docker', ['stop', 'ep-alertmanager'], { stdio: 'ignore' });
    let alarmAt = 0;
    try {
      await waitFor(async () => (await received('/alerts/deadman')).some((d) => d.body?.status === 'firing'), 300_000, () => 'the deadman alarm at /alerts/deadman');
      alarmAt = Date.now();
    } finally {
      execFileSync('docker', ['start', 'ep-alertmanager'], { stdio: 'ignore' });
    }
    await waitFor(async () => (await received('/alerts/deadman')).some((d) => d.body?.status === 'resolved'), 240_000, () => 'the deadman resolved after Alertmanager came back');
    report.deadman = { alarm_after_s: Math.round((alarmAt - t0) / 1000), resolved_after_restart_s: Math.round((Date.now() - alarmAt) / 1000), silence_window_s: 180 };
    expect(alarmAt - t0).toBeLessThan(260_000); // 180 s of silence (counted from the last heartbeat) + the 10 s check
    await sleep(500);
  });
});
