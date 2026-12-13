// Step 10.3: the demo's ingest load (tools/demo runs it; not meant to be run by hand, but it can be).
//
//   steady   every tenant of TENANTS at its rate for DURATION, a realistic type mix
//   spike    SPIKE_TENANT at SPIKE_X x its rate from SPIKE_AT for SPIKE_FOR (ramping arrival rate, 5 s ramps)
//   noisy    NOISY_TENANT at NOISY_RATE from NOISY_AT for NOISY_FOR (far over its limit: 429s)
//
// Env: BASE_URL (http://localhost:8000), TENANTS ("demo-acme=200,demo-globex=200"), KEYS_FILE is read by the runner,
// which passes KEY_<TENANT> variables, DURATION (300s), SPIKE_TENANT/SPIKE_X/SPIKE_AT/SPIKE_FOR, NOISY_TENANT/
// NOISY_RATE/NOISY_AT/NOISY_FOR, RUN_ID (8 hex: event ids start with it, so `audit end RUN_ID` reconciles exactly this
// run), SUMMARY_PATH (the audit's k6 summary format, loadtests/k6/stage-2/ingest-kafka.js).
// API keys never appear in output: requests are tagged by tenant only.
import http from 'k6/http';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8000';
const RUN_ID = (__ENV.RUN_ID || '').toLowerCase();
if (!/^[0-9a-f]{8}$/.test(RUN_ID)) throw new Error('RUN_ID must be 8 hex characters');
const SUMMARY_PATH = __ENV.SUMMARY_PATH || 'k6-summary.json';
const DURATION_S = parseInt(__ENV.DURATION || '300', 10);
const keyOf = (t) => {
  const k = __ENV[`KEY_${t.toUpperCase().replace(/-/g, '_')}`];
  if (!k) throw new Error(`no API key for ${t} (make demo-seed)`);
  return k;
};
const tenants = (__ENV.TENANTS || 'demo-acme=200,demo-globex=200')
  .split(',')
  .filter(Boolean)
  .map((x) => {
    const [t, r] = x.split('=');
    return { t, rate: Number(r) };
  });

// type mix of a shop: what the Overview's per-type chart shows
const MIX = [
  ['page.view', 0.5],
  ['order.created', 0.3],
  ['signup', 0.15],
  ['payment.failed', 0.05],
];
const pickType = () => {
  let x = Math.random();
  for (const [t, p] of MIX) if ((x -= p) < 0) return t;
  return MIX[0][0];
};

const scenarios = {};
const vus = (rate) => ({ preAllocatedVUs: Math.max(10, Math.ceil(rate / 20)), maxVUs: Math.max(50, Math.ceil(rate / 2)) });
for (const { t, rate } of tenants) {
  if (rate <= 0) continue;
  const spike = __ENV.SPIKE_TENANT === t;
  if (spike) {
    const at = parseInt(__ENV.SPIKE_AT || '60', 10);
    const len = parseInt(__ENV.SPIKE_FOR || '60', 10);
    const peak = rate * Number(__ENV.SPIKE_X || 100);
    scenarios[`steady_${t}`] = {
      executor: 'ramping-arrival-rate', exec: 'send', env: { TENANT: t }, startRate: rate, timeUnit: '1s', ...vus(peak),
      stages: [
        { target: rate, duration: `${at}s` },
        { target: peak, duration: '5s' },
        { target: peak, duration: `${Math.max(1, len - 10)}s` },
        { target: rate, duration: '5s' },
        { target: rate, duration: `${Math.max(1, DURATION_S - at - len)}s` },
      ],
    };
  } else {
    scenarios[`steady_${t}`] = { executor: 'constant-arrival-rate', exec: 'send', env: { TENANT: t }, rate, timeUnit: '1s', duration: `${DURATION_S}s`, ...vus(rate) };
  }
}
if (__ENV.NOISY_TENANT) {
  const rate = Number(__ENV.NOISY_RATE || 1000);
  scenarios.noisy = {
    executor: 'constant-arrival-rate', exec: 'send', env: { TENANT: __ENV.NOISY_TENANT }, rate, timeUnit: '1s',
    startTime: `${parseInt(__ENV.NOISY_AT || '30', 10)}s`, duration: `${parseInt(__ENV.NOISY_FOR || '120', 10)}s`, ...vus(rate),
  };
}
export const options = { scenarios, discardResponseBodies: true, summaryTrendStats: ['p(50)', 'p(99)', 'max'] };

const sent = new Counter('audit_sent');
const s202 = new Counter('audit_status_202');
const s4xx = new Counter('audit_status_4xx');
const s503 = new Counter('audit_status_503');
const sOther = new Counter('audit_status_other');
const netErr = new Counter('audit_network_errors');
const unique202 = new Counter('audit_unique_202');
const s429 = new Counter('demo_status_429');

const hex = (n) => {
  let s = '';
  for (let i = 0; i < n; i++) s += ((Math.random() * 16) | 0).toString(16);
  return s;
};
const eventId = () => `${RUN_ID}-${hex(4)}-4${hex(3)}-${'89ab'[(Math.random() * 4) | 0]}${hex(3)}-${hex(12)}`;

export function send() {
  const t = __ENV.TENANT;
  const type = pickType();
  const body = JSON.stringify({ event_id: eventId(), type, occurred_at: new Date().toISOString(), schema_version: 1, payload: { amount: Math.round(Math.random() * 20000) / 100 } });
  sent.add(1, { tenant: t });
  const res = http.post(`${BASE_URL}/v1/events`, body, { headers: { 'content-type': 'application/json', authorization: `Bearer ${keyOf(t)}` }, timeout: '30s', tags: { tenant: t } });
  if (res.status === 0) netErr.add(1, { tenant: t });
  else if (res.status === 202) {
    s202.add(1, { tenant: t });
    unique202.add(1, { tenant: t });
  } else if (res.status === 503) s503.add(1, { tenant: t });
  else if (res.status >= 400 && res.status < 500) {
    s4xx.add(1, { tenant: t });
    if (res.status === 429) s429.add(1, { tenant: t });
  } else sOther.add(1, { tenant: t });
}

export function handleSummary(data) {
  const c = (name) => (data.metrics[name] ? data.metrics[name].values.count : 0);
  const d = data.metrics.http_req_duration ? data.metrics.http_req_duration.values : {};
  const summary = {
    run_id: RUN_ID,
    sent: c('audit_sent'),
    by_status: { '202': c('audit_status_202'), '4xx': c('audit_status_4xx'), '503': c('audit_status_503'), other: c('audit_status_other') },
    network_errors: c('audit_network_errors'),
    unique_202: c('audit_unique_202'),
    status_429: c('demo_status_429'),
    dropped_iterations: c('dropped_iterations'),
    latency_ms: { p50: d['p(50)'] ?? null, p99: d['p(99)'] ?? null, max: d.max ?? null },
  };
  return {
    [SUMMARY_PATH]: JSON.stringify(summary, null, 2),
    stdout: `\ndemo k6: sent ${summary.sent}, 202 ${summary.by_status['202']}, 429 ${summary.status_429}, 503 ${summary.by_status['503']}, network errors ${summary.network_errors}, dropped ${summary.dropped_iterations}\n`,
  };
}
