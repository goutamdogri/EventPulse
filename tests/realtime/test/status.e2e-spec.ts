// S9-F8 end to end (plan step 6.6): the client's offline rule. A gateway of the suite's own (heartbeat 2 s) is frozen
// (SIGSTOP: no frame, no close, sockets open, what a dead host or network looks like). The client, applying uiState()
// from packages/realtime-protocol, must call it offline after 2 x heartbeat; then the gateway is replaced by a new
// process and the client reconnects and sees `status live`. Needs make up with the query-api prober on.

import { OFFLINE_HEARTBEATS, uiState } from '@eventpulse/realtime-protocol';
import { ingestTenant, issueTicket, toWs, wsConnect } from '../src/index.js';
import type { WsClient } from '../src/index.js';
import { GatewayProcess } from '../src/gateway-process.js';

const HEARTBEAT_MS = 2_000;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const ENV = { GW_INSTANCE_ID: 'gw-st-e2e', GW_REVOCATION: 'off', GW_HEARTBEAT_MS: String(HEARTBEAT_MS), GW_STATUS_INTERVAL_MS: '1000', GW_CONNECT_RATE_PER_IP: '100', GW_CONNECT_BURST_PER_IP: '100' };

let gw: GatewayProcess;
let key: string;

/** A client that records when it last received anything: a frame, or a WS ping (the heartbeat). */
async function connect(): Promise<{ c: WsClient; last: () => number }> {
  let t: { status: number; ticket?: string };
  while ((t = await issueTicket(key)).status === 429) await sleep(500);
  const r = await wsConnect(`${toWs(gw.url)}/v1/realtime/ws?ticket=${encodeURIComponent(t.ticket!)}`);
  if (!r.client) throw new Error(`refused ${r.rejectedStatus}`);
  let lastAt = Date.now();
  r.client.ws.on('message', () => (lastAt = Date.now()));
  r.client.ws.on('ping', () => (lastAt = Date.now()));
  await r.client.next((f) => f.type === 'hello');
  return { c: r.client, last: () => lastAt };
}

beforeAll(async () => {
  key = ingestTenant().key;
  gw = new GatewayProcess(8132, ENV);
  await gw.start();
  await gw.waitReady();
});

afterAll(async () => {
  await gw?.stop();
});

describe('connection status (end to end)', () => {
  it('gateway frozen -> offline after 2 x heartbeat; a new gateway -> reconnect, status live [G39.offline]', async () => {
    const { c, last } = await connect();
    const live = await c.next((f) => f.type === 'status' && f.pipeline === 'live', 20_000);
    const boot1 = c.frames.find((f) => f.type === 'hello').boot;
    const state = () => uiState({ now: Date.now(), sinceLastFrameMs: Date.now() - last(), heartbeatMs: HEARTBEAT_MS, pipeline: live.pipeline, newestDts: undefined });
    // While it runs, status every second and heartbeats keep the client online.
    for (let i = 0; i < 10; i++) {
      await sleep(500);
      expect(state()).toBe('live');
    }
    gw.signal('SIGSTOP');
    const frozenAt = Date.now();
    const lastBefore = last();
    while (state() !== 'offline') {
      if (Date.now() - frozenAt > 15_000) throw new Error('never offline');
      await sleep(100);
    }
    const after = Date.now() - lastBefore;
    console.log(`[status] gateway frozen: offline ${after} ms after the last frame (rule: > ${OFFLINE_HEARTBEATS} x ${HEARTBEAT_MS} ms)`);
    expect(after).toBeGreaterThan(OFFLINE_HEARTBEATS * HEARTBEAT_MS);
    expect(after).toBeLessThan(OFFLINE_HEARTBEATS * HEARTBEAT_MS + 1_000);
    c.ws.terminate();

    gw.signal('SIGCONT');
    await gw.stop();
    gw = new GatewayProcess(8132, ENV);
    await gw.start();
    await gw.waitReady();
    const again = await connect();
    const st = await again.c.next((f) => f.type === 'status', 5_000);
    const hello = again.c.frames.find((f) => f.type === 'hello');
    expect(hello.boot).not.toBe(boot1);
    if (st.pipeline !== 'live') await again.c.next((f) => f.type === 'status' && f.pipeline === 'live', 20_000);
    again.c.ws.terminate();
  });
});
