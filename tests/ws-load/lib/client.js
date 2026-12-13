// k6 client of the realtime gateway for the Stage 9 load and soak runs (step 9.4). Shared by ws-connect-ramp.js and
// ws-soak.js. One connection per VU iteration, held for `holdS` seconds:
//
//   ticket     minted here (rt1 HMAC-SHA256, packages/realtime-ticket) with the run's own key: run.sh starts its own
//              gateway with REALTIME_TICKET_KEYS=k6:<TICKET_KEY>. The gateway still spends each ticket once in Redis.
//   subs       two subscriptions on a synthetic tenant (tools/agg-flood data): `c` = 4 types, count; `o` = Overview,
//              types ["*"], top 8, avg. Both at the server's rate (4 Hz).
//   measures   handshake time (new WebSocket -> open), update frames and bytes, time between two updates of one
//              subscription, data age (receive time - newest dts of the frame), errors and close codes.
//
// Env: GW_WS (ws://localhost:8139/v1/realtime/ws), TICKET_KEY (base64), TENANTS (200), WS_COMPRESSION=deflate (offer
// permessage-deflate, as browsers always do; k6 does not by default).

import crypto from 'k6/crypto';
import encoding from 'k6/encoding';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';
import { setTimeout, clearTimeout } from 'k6/timers';
import { WebSocket } from 'k6/websockets';

export const connectOk = new Rate('ws_connect_ok');
export const handshake = new Trend('ws_handshake_ms', true);
export const updates = new Counter('ws_updates');
export const updateBytes = new Counter('ws_update_bytes');
export const snapshots = new Counter('ws_snapshots');
export const updateInterval = new Trend('ws_sub_update_interval_ms', true);
/** Span of 5 consecutive updates of one subscription: >= ~1 s means at most 4 frames in any second (4 Hz). One short
 * interval alone is not a breach: a late tick followed by an on-time one gives one, never a fifth frame in a second. */
export const span5 = new Trend('ws_sub_span5_ms', true);
export const dataAge = new Trend('ws_data_age_ms', true);
export const frameBytes = new Trend('ws_update_frame_bytes');
export const errors = new Counter('ws_errors');
export const closes = new Counter('ws_closes');

const WS = __ENV.GW_WS || 'ws://localhost:8139/v1/realtime/ws';
const TENANTS = Number(__ENV.TENANTS || 200);
const PARAMS = __ENV.WS_COMPRESSION === 'deflate' ? { compression: 'deflate' } : undefined;
const KEY = __ENV.TICKET_KEY ? encoding.b64decode(__ENV.TICKET_KEY, 'std') : null;

/** A connect ticket for `tenant` (aud realtime, 60 s), signed with the run's key (kid "k6"). */
export function ticket(tenant) {
  if (!KEY) throw new Error('TICKET_KEY is not set (run through tests/ws-load/run.sh)');
  const iat = Math.floor(Date.now() / 1000);
  const jti = `k6-${exec.vu.idInTest}-${exec.vu.iterationInScenario}-${Date.now()}`;
  const claims = { v: 1, tid: tenant, jti, kh: '6b36000000000000', iat, exp: iat + 60, aud: 'realtime', kid: 'k6' };
  const body = `rt1.${encoding.b64encode(JSON.stringify(claims), 'rawurl')}`;
  return `${body}.${crypto.hmac('sha256', KEY, body, 'base64rawurl')}`;
}

let warned = false;

/** One connection for `holdS` seconds (or until the server closes it). */
export function session(holdS) {
  const tenant = `synthetic-${exec.vu.idInTest % TENANTS}`;
  const t0 = Date.now();
  const ws = new WebSocket(`${WS}?ticket=${encodeURIComponent(ticket(tenant))}`, null, PARAMS);
  const lastUpdate = {};
  const recent = {};
  let opened = false;
  let timer = null;

  ws.onopen = () => {
    opened = true;
    connectOk.add(1);
    handshake.add(Date.now() - t0);
    ws.send(JSON.stringify({ type: 'subscribe', id: 'c', channel: 'aggregates', window: '1m', metric: 'count', types: ['t0', 't1', 't2', 't3'] }));
    ws.send(JSON.stringify({ type: 'subscribe', id: 'o', channel: 'aggregates', window: '1m', metric: 'avg', types: ['*'], top: 8 }));
    timer = setTimeout(() => ws.close(), holdS * 1000);
  };
  ws.onmessage = (e) => {
    const now = Date.now();
    const text = e.data;
    // cheap type check first: a JSON.parse of every frame would make k6 the bottleneck at 10k connections
    if (text.startsWith('{"type":"update"')) {
      const f = JSON.parse(text);
      updates.add(1);
      updateBytes.add(text.length);
      frameBytes.add(text.length, { sub: f.sub });
      if (lastUpdate[f.sub] !== undefined) updateInterval.add(now - lastUpdate[f.sub], { sub: f.sub });
      lastUpdate[f.sub] = now;
      const r = (recent[f.sub] = recent[f.sub] || []);
      r.push(now);
      if (r.length > 5) r.shift();
      if (r.length === 5) span5.add(r[4] - r[0], { sub: f.sub });
      let dts = 0;
      for (const c of f.data) if (c.dts > dts) dts = c.dts;
      if (dts > 0) dataAge.add(now - dts);
    } else if (text.startsWith('{"type":"snapshot"')) snapshots.add(1);
    else if (text.startsWith('{"type":"error"')) errors.add(1, { reason: 'error_frame' });
  };
  ws.onerror = (e) => {
    errors.add(1, { reason: opened ? 'socket' : 'connect' });
    if (!opened) {
      connectOk.add(0);
      if (!warned) {
        warned = true;
        console.warn(`first connect failure at ${exec.instance.vusActive} active VUs: ${e.error}`);
      }
    }
  };
  ws.onclose = (e) => {
    if (timer) clearTimeout(timer);
    closes.add(1, { code: String(e.code ?? '') });
  };
}
