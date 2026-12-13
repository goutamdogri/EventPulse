// Soak (Stage 9 step 9.4): CONNS connections (500) held for DURATION (60m) while tools/agg-flood writes at a steady
// high rate (and, for the spike run, x100 for 60 s in the middle). The gateway's memory trend comes from the gw-sample
// CSV (agg-flood report); this side checks the update rate per subscription and the data age.
// Run with: make ws-soak (tests/ws-load/run.sh soak).
import { session } from './lib/client.js';

const CONNS = Number(__ENV.CONNS || 500);
const DURATION = __ENV.DURATION || '60m';

export const options = {
  scenarios: {
    soak: { executor: 'per-vu-iterations', vus: CONNS, iterations: 1, maxDuration: `${parseInt(DURATION, 10) + 2}${DURATION.replace(/^\d+/, '')}` },
  },
  thresholds: {
    ws_connect_ok: ['rate>0.99'],
    ws_sub_span5_ms: ['p(1)>=900'],
    ws_data_age_ms: ['p(99)<5000'],
  },
  summaryTrendStats: ['avg', 'p(1)', 'p(50)', 'p(90)', 'p(99)', 'max'],
};

const seconds = (d) => {
  const m = /^(\d+)(s|m|h)$/.exec(d);
  return Number(m[1]) * { s: 1, m: 60, h: 3600 }[m[2]];
};

export default function () {
  session(seconds(DURATION));
}
