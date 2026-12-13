// S9-F10 (plan step 10.5): the noisy-tenant scene end to end. `tools/demo run noisy --short` sends demo-noisy far
// over its limit while demo-acme stays steady; the gateway's `usage` channel (real Redis counters written by the real
// ingest-api) must show demo-noisy's 429s and demo-acme's steady acceptance with no 429 at all (isolation).
// Needs make up and make demo-seed (.run/demo/keys.env). NOT run in step 10 (laptop capacity): see
// docs/plans/stage-9-deferred-runs.md.
//
// Tickets: the suite's gateway (:8134) gets a key ring of its own and the suite signs its tickets (as flood.int-spec);
// the gateway reads the usage counters of the same main Redis ingest-api writes.

import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseKeyRing, signTicket } from '@eventpulse/realtime-ticket';
import { toWs, wsConnect } from '../src/index.js';
import type { WsClient } from '../src/index.js';
import { GatewayProcess } from '../src/gateway-process.js';

const ROOT = resolve(import.meta.dirname, '../../..');
const KEYS = `dn:${randomBytes(32).toString('base64')}`;
const RING = parseKeyRing(KEYS);
const NOISY_LIMIT = 50; // tools/demo seed default
const STEADY = 200;

let gw: GatewayProcess;

interface UsageProbe {
  client: WsClient;
  /** second -> sample, latest wins (snapshot, then updates; removes ignored: the run is shorter than the window) */
  seconds: Map<string, { accepted: number | null; rate_limited: number | null }>;
}

async function usage(tenant: string): Promise<UsageProbe> {
  const { token } = signTicket(RING, { tenant, kh: '0123456789abcdef', ttlS: 60 });
  const r = await wsConnect(`${toWs(gw.url)}/v1/realtime/ws?ticket=${encodeURIComponent(token)}`);
  if (!r.client) throw new Error(`connect ${r.rejectedStatus} ${JSON.stringify(r.rejectedBody)}`);
  const p: UsageProbe = { client: r.client, seconds: new Map() };
  r.client.ws.on('message', (d) => {
    const f = JSON.parse(d.toString());
    if ((f.type === 'snapshot' || f.type === 'update') && f.sub === 'u') for (const x of f.data) p.seconds.set(x.key, x);
  });
  r.client.send({ type: 'subscribe', id: 'u', channel: 'usage' });
  await r.client.next((f) => f.type === 'snapshot' && f.sub === 'u', 10_000);
  return p;
}

const sum = (p: UsageProbe, k: 'accepted' | 'rate_limited') => [...p.seconds.values()].reduce((n, x) => n + (x[k] ?? 0), 0);

beforeAll(async () => {
  if (!existsSync(resolve(ROOT, '.run/demo/keys.env'))) throw new Error('make demo-seed first (.run/demo/keys.env)');
  gw = new GatewayProcess(8134, { GW_INSTANCE_ID: 'gw-demo-noisy', REALTIME_TICKET_KEYS: KEYS, GW_USAGE: 'on', GW_USAGE_WINDOW_S: '300' });
  await gw.start();
}, 180_000);

afterAll(async () => {
  await gw?.stop();
});

it('demo-noisy gets 429s and its usage channel shows them; demo-acme is unaffected', async () => {
  const noisy = await usage('demo-noisy');
  const acme = await usage('demo-acme');
  // steady 15 s, noisy 15 s at 20x its limit, after 15 s (scenarios.ts SHORT_S)
  const demo = spawn(process.execPath, ['--env-file-if-exists=infra/compose/.env', 'tools/demo/src/cli.ts', 'run', 'noisy', '--short'], { cwd: ROOT, stdio: ['ignore', 'pipe', 'pipe'] });
  const out: string[] = [];
  demo.stdout.on('data', (d) => out.push(String(d)));
  demo.stderr.on('data', (d) => out.push(String(d)));
  const code = await new Promise<number | null>((r) => demo.on('exit', r));
  expect(code, out.join('')).toBe(0);
  await new Promise((r) => setTimeout(r, 3000)); // the last seconds' polls

  const limited = sum(noisy, 'rate_limited');
  const accepted = sum(noisy, 'accepted');
  expect(limited).toBeGreaterThan(NOISY_LIMIT * 20 * 15 * 0.5); // most of 1,000/s for 15 s refused
  // accepted per second at most the limit (+ the burst once)
  const peak = Math.max(...[...noisy.seconds.values()].map((x) => x.accepted ?? 0));
  expect(peak).toBeLessThanOrEqual(NOISY_LIMIT * 2);
  expect(accepted).toBeGreaterThan(0);
  // isolation: acme never limited, and accepted about its steady rate over the run
  expect(sum(acme, 'rate_limited')).toBe(0);
  expect(sum(acme, 'accepted')).toBeGreaterThan(STEADY * 45 * 0.8);
  // no null seconds: Redis answered every poll
  expect([...acme.seconds.values()].filter((x) => x.accepted === null)).toEqual([]);
  noisy.client.close();
  acme.client.close();
}, 180_000);
