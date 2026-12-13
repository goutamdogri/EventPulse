// S9-F8 against the running pipeline (plan step 6.6). Needs make up with the query-api prober on (FRESHNESS_PROBE=true:
// it posts the __probe marker every 5 s that the pipeline status is derived from).
//
// Two gateway processes of the suite's own on the real aggregates.out: A with freshness from query-api, B with a
// query-api URL nothing listens on. "Stop the processor" = SIGSTOP on the processor make up started (it emits
// nothing, keeps its sockets), SIGCONT afterwards: nothing is lost and no state is rebuilt (src/pipeline-control.ts).

import { randomBytes } from 'node:crypto';
import { ingestTenant, issueTicket, pauseService, postEvent, resumeAll, resumeService, sseConnect, stackSetting, toWs, wsConnect } from '../src/index.js';
import type { SseConnection, WsClient } from '../src/index.js';
import { GatewayProcess } from '../src/gateway-process.js';

const STALE_MS = 10_000;
const TYPE = `rt.st.${randomBytes(3).toString('hex')}`;
const QUIET_TYPE = `rt.quiet.${randomBytes(3).toString('hex')}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const LIMITS = { GW_REVOCATION: 'off', GW_CONNECT_RATE_PER_IP: '500', GW_CONNECT_BURST_PER_IP: '500', GW_CONNECT_RATE_PER_TENANT: '500', GW_CONNECT_BURST_PER_TENANT: '500' };
const FAST = { GW_PIPELINE_STALE_MS: String(STALE_MS), GW_STATUS_INTERVAL_MS: '1000', GW_HEARTBEAT_MS: '2000', GW_FRESHNESS_POLL_MS: '2000', GW_SUB_IDLE_MS: '4000' };

let gwA: GatewayProcess;
let gwB: GatewayProcess;
let key: string;

async function ticket(): Promise<string> {
  for (;;) {
    const t = await issueTicket(key);
    if (t.status === 201) return t.ticket!;
    if (t.status !== 429) throw new Error(`ticket ${t.status}`);
    await sleep(500);
  }
}

async function openWs(gw: GatewayProcess): Promise<WsClient> {
  const r = await wsConnect(`${toWs(gw.url)}/v1/realtime/ws?ticket=${encodeURIComponent(await ticket())}`);
  if (!r.client) throw new Error(`refused ${r.rejectedStatus} ${JSON.stringify(r.rejectedBody)}`);
  await r.client.next((f) => f.type === 'hello');
  return r.client;
}

const spec = (id: string, type = TYPE) => ({ id, metric: 'count', window: '1m', types: [type] });
const lastStatus = (frames: any[]) => frames.filter((f) => f.type === 'status').at(-1);
const sseStatus = (c: SseConnection) => c.events.filter((e) => e.event === 'status').map((e) => JSON.parse(e.data)).at(-1);
const sum = (frames: any[], sub: string) => {
  const cells = new Map<string, number>();
  for (const f of frames) if (f.sub === sub && (f.type === 'snapshot' || f.type === 'update')) for (const d of f.data) cells.set(d.key, d.v);
  return [...cells.values()].reduce((a, b) => a + b, 0);
};
async function until(pred: () => boolean, ms: number, what: string): Promise<number> {
  const t0 = Date.now();
  while (!pred()) {
    if (Date.now() - t0 > ms) throw new Error(`timeout (${ms} ms) waiting for ${what}`);
    await sleep(100);
  }
  return Date.now() - t0;
}

beforeAll(async () => {
  key = ingestTenant().key;
  const probeKey = stackSetting('query-api', 'PROBE_API_KEY');
  gwA = new GatewayProcess(8130, { GW_INSTANCE_ID: 'gw-st-a', ...LIMITS, ...FAST, GW_QUERY_API_KEY: probeKey });
  gwB = new GatewayProcess(8131, { GW_INSTANCE_ID: 'gw-st-b', ...LIMITS, ...FAST, GW_QUERY_API_KEY: probeKey, GW_QUERY_API_URL: 'http://127.0.0.1:9' });
  await Promise.all([gwA.start(), gwB.start()]);
  await Promise.all([gwA.waitReady(), gwB.waitReady()]);
});

afterAll(async () => {
  resumeAll();
  await Promise.all([gwA?.stop(), gwB?.stop()]);
});

describe('pipeline status (real pipeline)', () => {
  it('processor stopped -> stalled over WS and SSE, heartbeats go on; resumed -> live on the same connections, updates resume [G39.stalled]', async () => {
    const ws = await openWs(gwA);
    let pings = 0;
    ws.ws.on('ping', () => pings++);
    ws.send({ type: 'subscribe', ...spec('s') });
    await ws.next((f) => f.type === 'snapshot');
    const sse = await sseConnect(`${gwA.url}/v1/realtime/sse?ticket=${encodeURIComponent(await ticket())}&subs=${encodeURIComponent(JSON.stringify([spec('e')]))}`);
    await until(() => lastStatus(ws.frames)?.pipeline === 'live' && sseStatus(sse)?.pipeline === 'live', 20_000, 'live before the test');

    await postEvent(key, TYPE, 1);
    await until(() => sum(ws.frames, 's') >= 1, 15_000, 'the first event over WS');

    pauseService('processor');
    const t0 = Date.now();
    const pings0 = pings;
    const comments0 = sse.comments.length;
    try {
      const wsAfter = await until(() => lastStatus(ws.frames)?.pipeline === 'stalled', STALE_MS + 10_000, 'WS status stalled');
      await until(() => sseStatus(sse)?.pipeline === 'stalled', 3_000, 'SSE status stalled');
      console.log(`[status] processor paused: stalled after ${wsAfter} ms (GW_PIPELINE_STALE_MS ${STALE_MS} + time since the last probe)`);
      expect(wsAfter).toBeLessThanOrEqual(STALE_MS + 6_000);
      await postEvent(key, TYPE, 1); // waits in events.raw
      await sleep(2_000);
      expect(pings - pings0).toBeGreaterThanOrEqual(Math.floor((Date.now() - t0) / 2000) - 1); // heartbeats every 2 s
      expect(sse.comments.length - comments0).toBeGreaterThanOrEqual(3);
      expect(ws.frames.filter((f) => f.type === 'update' && f.sub === 's' && f.ts > t0 + 2000)).toEqual([]); // nothing moves
      const st = await (await fetch(`${gwA.url}/v1/realtime/status`)).json();
      expect(st).toMatchObject({ pipeline: 'stalled', ready: true, draining: false });
    } finally {
      resumeService('processor');
    }
    const back = await until(() => lastStatus(ws.frames)?.pipeline === 'live' && sseStatus(sse)?.pipeline === 'live', 30_000, 'live again');
    await until(() => sum(ws.frames, 's') >= 2, 15_000, 'the event sent while stalled');
    console.log(`[status] processor resumed: live again after ${back} ms; the held event arrived`);
    expect(ws.frames.filter((f) => f.type === 'hello')).toHaveLength(1); // the same connection, never reconnected
    expect(ws.ws.readyState).toBe(1);
    ws.ws.terminate();
    sse.close();
  });

  it('query-api unreachable -> freshness null, pipeline still live; reachable -> the prober p50 / p99', async () => {
    const a = await openWs(gwA);
    const b = await openWs(gwB);
    await until(() => lastStatus(a.frames)?.freshness?.p50_s != null && lastStatus(b.frames)?.pipeline === 'live', 20_000, 'status from both');
    expect(lastStatus(b.frames).freshness).toBeNull();
    expect(lastStatus(a.frames).freshness).toEqual({ p50_s: expect.any(Number), p99_s: expect.any(Number) });
    const m = await (await fetch(`${gwB.url}/metrics`)).text();
    expect(Number(/^ep_gw_freshness_fetches_total\{result="error"\} (\S+)$/m.exec(m)?.[1])).toBeGreaterThan(0);
    a.ws.terminate();
    b.ws.terminate();
  });

  it('a subscription with no new events while the pipeline is live -> idle once; data age and probe age exported', async () => {
    const c = await openWs(gwA);
    c.send({ type: 'subscribe', ...spec('q', QUIET_TYPE) });
    const snap = await c.next((f) => f.type === 'snapshot');
    const idle = await c.next((f) => f.type === 'idle', 10_000);
    expect(idle).toMatchObject({ sub: 'q', since: expect.any(Number) });
    expect(idle.ts - idle.since).toBeGreaterThanOrEqual(4000);
    expect(Math.abs(idle.since - snap.ts)).toBeLessThan(50);
    await sleep(5_000);
    expect(c.frames.filter((f) => f.type === 'idle')).toHaveLength(1);
    const m = await (await fetch(`${gwA.url}/metrics`)).text();
    const probeAge = Number(/^ep_gw_probe_age_seconds (\S+)$/m.exec(m)?.[1]);
    expect(probeAge).toBeGreaterThanOrEqual(0);
    expect(probeAge).toBeLessThan(STALE_MS / 1000);
    expect(Number(/^ep_gw_pipeline_status\{status="live"\} (\S+)$/m.exec(m)?.[1])).toBe(1);
    // The watermark follows the active partitions (the probe marker's at least), not an idle one days behind.
    const st = await (await fetch(`${gwA.url}/v1/realtime/status`)).json();
    expect(Date.now() - st.watermark_ms).toBeLessThan(5 * 60_000);
    c.ws.terminate();
  });
});
