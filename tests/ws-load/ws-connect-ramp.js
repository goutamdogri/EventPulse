// Connections per node (Stage 9 step 9.4): ramp 1k -> 5k -> 10k connections to ONE gateway (its own port, not the
// edge), each with 2 subscriptions at 4 Hz on synthetic tenants, while tools/agg-flood writes them. Stops at the first
// sustained connect failure (abortOnFail): which resource ran out is in the gw-sample CSV at that moment.
// Run with: make ws-load-ramp (tests/ws-load/run.sh ramp).
import { session } from './lib/client.js';

const STEP = (__ENV.STEPS || '1000,5000,10000').split(',').map(Number);
const RAMP = __ENV.RAMP || '90s';
const HOLD = __ENV.HOLD || '60s';
const stages = [];
for (const n of STEP) stages.push({ duration: RAMP, target: n }, { duration: HOLD, target: n });
const totalS = stages.reduce((s, x) => s + parseInt(x.duration, 10), 0);

export const options = {
  scenarios: {
    ramp: { executor: 'ramping-vus', startVUs: 0, stages, gracefulRampDown: '5s', gracefulStop: '10s' },
  },
  // No rate threshold here: at thousands of VUs k6 itself stamps queued messages late (bunched), so the gateway's
  // ep_gw_sub_send_interval_seconds is the authority for the 4 Hz bound in this run; ws-soak.js checks it client-side.
  thresholds: {
    ws_connect_ok: [{ threshold: 'rate>0.99', abortOnFail: true, delayAbortEval: '20s' }],
  },
  summaryTrendStats: ['avg', 'p(1)', 'p(50)', 'p(90)', 'p(99)', 'max'],
};

// every VU holds its connection until the end of the run
export default function () {
  session(totalS + 30);
}
