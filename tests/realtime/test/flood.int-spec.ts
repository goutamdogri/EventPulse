// S9-F9 against real Kafka and real sockets (plan step 9.6): tools/agg-flood at 100x its steady rate for 30 s. Every
// subscription's update rate stays at 4 Hz at most whatever the input, and when the flood stops every client's view
// equals a fresh snapshot (the store). Gateway CPU, records in and bytes out are recorded before, during and after
// (docs/generated/realtime-flood.json). Needs make up.
//
// Tickets: the suite's gateway gets a key ring of its own and the suite signs tickets for synthetic-* tenants with it
// (query-api only issues tickets for real tenants); the gateway still spends each one in Redis.

import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseKeyRing, signTicket } from '@eventpulse/realtime-ticket';
import { toWs, wsConnect } from '../src/index.js';
import type { WsClient } from '../src/index.js';
import { GatewayProcess, createTestTopic, deleteTestTopic } from '../src/gateway-process.js';

const ROOT = resolve(import.meta.dirname, '../../..');
const TOPIC = `rt-test-flood-${randomBytes(3).toString('hex')}`;
const KEYS = `fl:${randomBytes(32).toString('base64')}`;
const RING = parseKeyRing(KEYS);
const TENANTS = 10;
const STEADY = 200; // records/s
const SPIKE_X = 100;
const PHASES = { steadyS: 10, spikeS: 30, afterS: 10 };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

let gw: GatewayProcess;
let flood: ChildProcess | null = null;
const floodLog: string[] = [];

interface Probe {
  tenant: string;
  client: WsClient;
  /** receive times of update frames, per subscription */
  times: Record<string, number[]>;
}

const SUBS = [
  { type: 'subscribe', id: 'c', channel: 'aggregates', window: '1m', metric: 'count', types: ['t0', 't1', 't2', 't3'] },
  { type: 'subscribe', id: 'o', channel: 'aggregates', window: '1m', metric: 'avg', types: ['*'], top: 8 },
];

async function open(tenant: string): Promise<Probe> {
  const { token } = signTicket(RING, { tenant, kh: '0123456789abcdef', ttlS: 60 });
  const r = await wsConnect(`${toWs(gw.url)}/v1/realtime/ws?ticket=${encodeURIComponent(token)}`);
  if (!r.client) throw new Error(`connect ${r.rejectedStatus} ${JSON.stringify(r.rejectedBody)}`);
  const p: Probe = { tenant, client: r.client, times: { c: [], o: [] } };
  r.client.ws.on('message', (d) => {
    const text = d.toString();
    if (text.startsWith('{"type":"update"')) p.times[JSON.parse(text).sub]?.push(Date.now());
  });
  for (const s of SUBS) r.client.send(s);
  for (const s of SUBS) await r.client.next((f) => f.type === 'snapshot' && f.sub === s.id, 10_000);
  return p;
}

/** key -> value after applying snapshot, updates and removes in order (one subscription). */
function view(frames: any[], sub: string): Record<string, number | null> {
  const cells: Record<string, number | null> = {};
  for (const f of frames) {
    if (f.sub !== sub || (f.type !== 'snapshot' && f.type !== 'update')) continue;
    if (f.type === 'snapshot') for (const k of Object.keys(cells)) delete cells[k];
    for (const k of f.remove ?? []) delete cells[k];
    for (const d of f.data) cells[d.key] = d.v;
  }
  return cells;
}

async function sample(): Promise<{ t: number; cpuS: number; recordsIn: number; bytesOut: number; updatesIn: number; conflated: number }> {
  const text = await (await fetch(`${gw.url}/metrics`)).text();
  const sum = (re: RegExp) => [...text.matchAll(re)].reduce((s, m) => s + Number(m[1]), 0);
  return {
    t: Date.now(),
    cpuS: sum(/^process_cpu_seconds_total (\S+)$/gm),
    recordsIn: sum(new RegExp(`^ep_gw_records_in_total\\{topic="${TOPIC}"\\} (\\S+)$`, 'gm')),
    bytesOut: sum(/^ep_gw_bytes_out_total\{[^}]*\} (\S+)$/gm),
    updatesIn: sum(/^ep_gw_updates_in_total (\S+)$/gm),
    conflated: sum(/^ep_gw_conflated_total (\S+)$/gm),
  };
}

beforeAll(async () => {
  await createTestTopic(TOPIC, 6);
  gw = new GatewayProcess(8133, {
    GW_INSTANCE_ID: 'gw-flood',
    REALTIME_TICKET_KEYS: KEYS,
    GW_SYNTHETIC_TOPIC: TOPIC,
    GW_ALERTS: 'off',
    GW_REVOCATION: 'off',
    GW_CONNECT_RATE_PER_IP: '500',
    GW_CONNECT_BURST_PER_IP: '500',
    GW_CONNECT_RATE_PER_TENANT: '500',
    GW_CONNECT_BURST_PER_TENANT: '500',
  });
  await gw.start();
  await gw.waitReady(120_000);
}, 180_000);

afterAll(async () => {
  flood?.kill('SIGTERM');
  await gw?.stop();
  await deleteTestTopic(TOPIC);
});

it('100x input for 30 s: every subscription stays at <= 4 frames/s, and the final views equal the store [G35.flood]', async () => {
  // two connections per tenant, before the flood (their snapshots are empty or small)
  const probes: Probe[] = [];
  for (let i = 0; i < TENANTS; i++) for (let j = 0; j < 2; j++) probes.push(await open(`synthetic-${i}`));

  const total = PHASES.steadyS + PHASES.spikeS + PHASES.afterS;
  flood = spawn(
    process.execPath,
    [resolve(ROOT, 'tools/agg-flood/src/cli.ts'), 'run', '--topic', TOPIC, '--rate', `${STEADY}/s`, '--tenants', String(TENANTS), '--types', '10', '--windows', '3',
      '--spike-at', `${PHASES.steadyS}s`, '--spike-x', String(SPIKE_X), '--spike-for', `${PHASES.spikeS}s`, '--duration', `${total}s`],
    { cwd: ROOT, env: process.env, stdio: ['ignore', 'pipe', 'pipe'] },
  );
  flood.stderr!.on('data', (b: Buffer) => floodLog.push(...b.toString().split('\n').filter(Boolean)));
  const exited = new Promise<number | null>((r) => flood!.on('exit', (c) => r(c)));
  while (!floodLog.some((l) => l.startsWith('agg-flood ->'))) await sleep(50);
  const started = Date.now();
  const s0 = await sample();
  await sleep(PHASES.steadyS * 1000);
  const s1 = await sample();
  await sleep(PHASES.spikeS * 1000);
  const s2 = await sample();
  expect(await exited).toBe(0);
  const s3 = await sample();
  await sleep(2_000); // the last changes reach every subscription (4 Hz) and the reader's lag is gone
  const s4 = await sample();

  const phase = (a: typeof s0, b: typeof s0) => {
    const dt = (b.t - a.t) / 1000;
    return {
      seconds: +dt.toFixed(1),
      records_in_per_s: Math.round((b.recordsIn - a.recordsIn) / dt),
      cpu_pct: +(((b.cpuS - a.cpuS) / dt) * 100).toFixed(1),
      bytes_out_per_s: Math.round((b.bytesOut - a.bytesOut) / dt),
      conflated_pct: b.updatesIn > a.updatesIn ? +((100 * (b.conflated - a.conflated)) / (b.updatesIn - a.updatesIn)).toFixed(1) : 0,
    };
  };
  const report = { before: phase(s0, s1), spike: phase(s1, s2), after: phase(s2, s3) };

  // 4 Hz at most: any 5 consecutive updates of one subscription span at least ~1 s (jitter: tick 25 ms, the socket)
  let minSpan5 = Infinity;
  let maxPerSub = 0;
  for (const p of probes)
    for (const ts of Object.values(p.times)) {
      maxPerSub = Math.max(maxPerSub, ts.length);
      for (let i = 4; i < ts.length; i++) minSpan5 = Math.min(minSpan5, ts[i] - ts[i - 4]);
    }
  const elapsedS = (s4.t - started) / 1000;
  writeFileSync(
    resolve(ROOT, 'docs/generated/realtime-flood.json'),
    `${JSON.stringify({ generated_by: 'make realtime-int-test (tests/realtime/test/flood.int-spec.ts)', date: new Date().toISOString(), params: { steady_rps: STEADY, spike_x: SPIKE_X, phases_s: PHASES, tenants: TENANTS, cells: TENANTS * 10 * 3, connections: probes.length, subscriptions_per_connection: SUBS.length }, phases: report, max_updates_per_subscription: maxPerSub, elapsed_s: +elapsedS.toFixed(1), min_span_of_5_updates_ms: minSpan5, agg_flood: floodLog.filter((l) => l.startsWith('t=')) }, null, 2)}\n`,
  );
  process.stderr.write(`${JSON.stringify(report)}\n`);

  // the flood really was ~100x: the gateway read far more during the spike (what a laptop producer reaches is logged)
  expect(report.spike.records_in_per_s).toBeGreaterThan(20 * report.before.records_in_per_s);
  expect(minSpan5).toBeGreaterThanOrEqual(900);
  expect(maxPerSub).toBeLessThanOrEqual(Math.ceil(elapsedS * 4) + 2);

  // final state: every client's view equals a fresh snapshot of the same subscriptions
  const fresh = new Map<string, Probe>();
  for (let i = 0; i < TENANTS; i++) fresh.set(`synthetic-${i}`, await open(`synthetic-${i}`));
  for (const p of probes) {
    const f = fresh.get(p.tenant)!;
    for (const s of SUBS) {
      const got = view(p.client.frames, s.id);
      expect(Object.keys(got).length, `${p.tenant} ${s.id}`).toBeGreaterThan(0);
      expect(got, `${p.tenant} ${s.id}`).toEqual(view(f.client.frames, s.id));
    }
  }
  for (const p of [...probes, ...fresh.values()]) p.client.close();
}, 180_000);
