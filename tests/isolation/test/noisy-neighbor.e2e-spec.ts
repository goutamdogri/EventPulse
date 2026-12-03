// S5-F10 (step 7): one tenant floods; the others must not notice.
//
// One ingest node (AUTH_SOURCE=postgres, limits from the admin API), NORMAL_TENANTS tenants (default 5) at
// NORMAL_RPS each (default 40/s) and one flood tenant whose limit is FLOOD_RATE/s (default 20) offered
// FLOOD_MULTIPLIER x that (default 50 -> 1 000 req/s) from its own process. Three phases of PHASE_S seconds (60;
// SHORT=1: 20), each on a fresh node:
//
//   baseline          normal tenants only, limits on
//   flood, limits off RATE_LIMIT_ENABLED=false: documents the before (not asserted)
//   flood, limits on  the claim
//
// Pass: for every normal tenant p99(flood, on) <= p99(baseline) x (1 + ISOLATION_BOUND) (0.20), zero 429 and zero 5xx
// for normal tenants, and the flood tenant's accepted rate after its burst within 10 % of its limit. Latency is
// measured at the client from each request's scheduled send time (open loop), 202s only.
// Report: docs/generated/test-reports/isolation.json (API CPU, Redis CPU, events per partition, per-tenant numbers).
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { Redis } from 'ioredis';
import { ADMIN_KEY, OutboxLane, waitHttpReady } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { createTopicNamed, deleteTopic, sleep, withAdmin } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { openLoop, summarize } from '../src/load.js';
import type { LoadResult } from '../src/load.js';

const SHORT = process.env.SHORT === '1';
const PHASE_S = Number(process.env.PHASE_S ?? (SHORT ? 20 : 60));
const NORMAL_TENANTS = Number(process.env.NORMAL_TENANTS ?? 5);
const NORMAL_RPS = Number(process.env.NORMAL_RPS ?? 40);
const FLOOD_RATE = Number(process.env.FLOOD_RATE ?? 20);
const FLOOD_MULTIPLIER = Number(process.env.FLOOD_MULTIPLIER ?? 50);
const BOUND = Number(process.env.ISOLATION_BOUND ?? 0.2);
/** Discarded load at the phase's own rates before measuring: a fresh node's first seconds (Kafka connections,
 *  partition metadata, JIT) are not what the bound is about. */
const WARMUP_S = Number(process.env.WARMUP_S ?? 5);
const REPORT = resolve(import.meta.dirname, '../../../docs/generated/test-reports/isolation.json');

const limits = (rate: number, burst: number) => ({ rate_per_s: rate, burst, max_payload_bytes: 4_096, max_inflight: 64, action_rate_per_min: 60, action_concurrency: 4, max_rules: 100 });

async function adminCall(admin: NodeProcess, method: string, path: string, body?: unknown): Promise<{ status: number; body: any }> {
  const r = await fetch(admin.url(path), { method, headers: { authorization: `Bearer ${ADMIN_KEY}`, 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
  return { status: r.status, body: await r.json().catch(() => null) };
}

async function waitInvalidatorReady(ingest: NodeProcess, timeoutMs = 30_000) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    const s = await ingest.json('/debug/cache');
    if (s.invalidator?.ready && s.invalidator?.caughtUp) return;
    await sleep(200);
  }
  throw new Error(`invalidator not ready\n${ingest.log.join('')}`);
}

async function metricSum(ingest: NodeProcess, name: string): Promise<number> {
  const text = await (await fetch(ingest.url('/metrics'))).text();
  let sum = 0;
  for (const line of text.split('\n')) {
    const m = line.match(/^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})? (\S+)$/);
    if (m && m[1] === name) sum += Number(m[3]);
  }
  return sum;
}

async function redisCpuS(redis: Redis): Promise<number> {
  const info = await redis.info('cpu');
  const v = (k: string) => Number(info.match(new RegExp(`^${k}:([\\d.]+)`, 'm'))?.[1] ?? 0);
  return v('used_cpu_sys') + v('used_cpu_user');
}

async function partitionOffsets(topic: string): Promise<Map<number, number>> {
  return withAdmin(async (a) => new Map((await a.fetchTopicOffsets(topic)).map((p: any) => [p.partition, Number(p.high)])));
}

function runFlood(url: string, key: string, rate: number, seconds: number): Promise<ReturnType<typeof summarize>> {
  return new Promise((resolveP, reject) => {
    const p = spawn(process.execPath, [resolve(import.meta.dirname, '../src/flood.ts'), url, key, String(rate), String(seconds)], { stdio: ['ignore', 'pipe', 'pipe'] });
    let out = '';
    let err = '';
    p.stdout.on('data', (d) => (out += d));
    p.stderr.on('data', (d) => (err += d));
    p.once('exit', (code) => (code === 0 ? resolveP(JSON.parse(out.trim().split('\n').pop()!)) : reject(new Error(`flood exited ${code}: ${err}`))));
  });
}

interface Phase {
  name: string;
  normal: Record<string, ReturnType<typeof summarize>>;
  flood: ReturnType<typeof summarize> | null;
  api_cpu_s: number;
  api_cpu_pct: number;
  redis_cpu_s: number;
  events_per_partition: Record<string, number>;
  limit_denials: number;
}

describe(`noisy neighbor (S5-F10): ${NORMAL_TENANTS} tenants x ${NORMAL_RPS}/s, flood ${FLOOD_MULTIPLIER} x ${FLOOD_RATE}/s, ${PHASE_S} s phases`, () => {
  let lane: OutboxLane;
  let admin: NodeProcess;
  let topic: string;
  let redis: Redis;
  const keys: Record<string, string> = {};
  let floodTenant: string;
  const normals: string[] = [];
  const phases: Record<string, Phase> = {};

  beforeAll(async () => {
    lane = await OutboxLane.create(3);
    topic = await createTopicNamed(`events-iso-${randomUUID()}`, 6);
    admin = lane.admin();
    lane.relay();
    await waitHttpReady(admin);
    redis = new Redis(process.env.REDIS_STATS_URL ?? 'redis://localhost:6379');
    const tag = randomUUID().slice(0, 6);
    floodTenant = await lane.addTenant(`iso_flood_${tag}`);
    for (let i = 0; i < NORMAL_TENANTS; i++) normals.push(await lane.addTenant(`iso_n${i}_${tag}`));
    for (const t of normals) expect((await adminCall(admin, 'PUT', `/v1/admin/tenants/${t}/limits`, limits(NORMAL_RPS * 5, NORMAL_RPS * 10))).status).toBe(200);
    expect((await adminCall(admin, 'PUT', `/v1/admin/tenants/${floodTenant}/limits`, limits(FLOOD_RATE, FLOOD_RATE))).status).toBe(200);
    for (const t of [floodTenant, ...normals]) {
      const k = await adminCall(admin, 'POST', `/v1/admin/tenants/${t}/api-keys`, { label: 'isolation' });
      expect(k.status).toBe(201);
      keys[t] = k.body.api_key;
    }
  }, 180_000);

  afterAll(async () => {
    redis?.disconnect();
    await lane?.cleanup();
    if (topic) await deleteTopic(topic);
  });

  async function phase(name: string, opts: { flood: boolean; limits: boolean }): Promise<Phase> {
    const ingest = lane.ingest({ KAFKA_TOPIC: topic, RATE_LIMIT_ENABLED: String(opts.limits), LOG_ENABLED: 'false' });
    try {
      await waitHttpReady(ingest);
      await waitInvalidatorReady(ingest);
      // Warm up at the phase's normal rates (every tenant's key and config cache, the producer's connections to every
      // partition leader, the JIT), discard it, then let the buckets refill.
      await Promise.all([
        openLoop({ url: ingest.url(''), apiKey: keys[floodTenant], ratePerS: FLOOD_RATE / 2, seconds: WARMUP_S }),
        ...normals.map((t) => openLoop({ url: ingest.url(''), apiKey: keys[t], ratePerS: NORMAL_RPS, seconds: WARMUP_S })),
      ]);
      await sleep(Math.ceil((FLOOD_RATE / FLOOD_RATE) * 1_000) + 1_000);

      const cpu0 = await metricSum(ingest, 'process_cpu_seconds_total');
      const denied0 = await metricSum(ingest, 'ep_ratelimit_denied_total');
      const rcpu0 = await redisCpuS(redis);
      const off0 = await partitionOffsets(topic);
      const t0 = Date.now();
      const flood = opts.flood ? runFlood(ingest.url(''), keys[floodTenant], FLOOD_RATE * FLOOD_MULTIPLIER, PHASE_S) : Promise.resolve(null);
      const normal = await Promise.all(normals.map((t) => openLoop({ url: ingest.url(''), apiKey: keys[t], ratePerS: NORMAL_RPS, seconds: PHASE_S })));
      const floodResult = await flood;
      const wall = (Date.now() - t0) / 1000;
      const cpu = (await metricSum(ingest, 'process_cpu_seconds_total')) - cpu0;
      const off1 = await partitionOffsets(topic);
      const p: Phase = {
        name,
        normal: Object.fromEntries(normals.map((t, i) => [t, summarize(normal[i] as LoadResult)])),
        flood: floodResult,
        api_cpu_s: Number(cpu.toFixed(2)),
        api_cpu_pct: Number(((cpu / wall) * 100).toFixed(1)),
        redis_cpu_s: Number(((await redisCpuS(redis)) - rcpu0).toFixed(3)),
        events_per_partition: Object.fromEntries([...off1].map(([k, v]) => [String(k), v - (off0.get(k) ?? 0)])),
        limit_denials: (await metricSum(ingest, 'ep_ratelimit_denied_total')) - denied0,
      };
      phases[name] = p;
      return p;
    } finally {
      await ingest.stop();
    }
  }

  it('baseline, flood with limits off, flood with limits on: normal tenants keep their p99 within the bound', async () => {
    const base = await phase('baseline', { flood: false, limits: true });
    const off = await phase('flood_limits_off', { flood: true, limits: false });
    const on = await phase('flood_limits_on', { flood: true, limits: true });

    const perTenant = normals.map((t) => ({
      tenant: t,
      baseline_p99_ms: base.normal[t].p99_ms,
      limits_off_p99_ms: off.normal[t].p99_ms,
      limits_on_p99_ms: on.normal[t].p99_ms,
      ratio_on: Number((on.normal[t].p99_ms / base.normal[t].p99_ms).toFixed(3)),
      ratio_off: Number((off.normal[t].p99_ms / base.normal[t].p99_ms).toFixed(3)),
    }));
    const floodAccepted = on.flood?.statuses['202'] ?? 0;
    const floodSustained = (floodAccepted - FLOOD_RATE) / (on.flood?.seconds ?? PHASE_S);
    const report = {
      generated_at: new Date().toISOString(),
      config: { phase_s: PHASE_S, normal_tenants: NORMAL_TENANTS, normal_rps: NORMAL_RPS, flood_rate: FLOOD_RATE, flood_multiplier: FLOOD_MULTIPLIER, bound: BOUND, nodes: 1 },
      per_tenant: perTenant,
      worst_ratio_on: Math.max(...perTenant.map((p) => p.ratio_on)),
      worst_ratio_off: Math.max(...perTenant.map((p) => p.ratio_off)),
      flood_sustained_per_s: Number(floodSustained.toFixed(2)),
      phases,
    };
    mkdirSync(resolve(REPORT, '..'), { recursive: true });
    writeFileSync(REPORT, `${JSON.stringify(report, null, 2)}\n`);
    console.log(JSON.stringify({ per_tenant: perTenant, flood_sustained_per_s: report.flood_sustained_per_s, api_cpu_pct: { base: base.api_cpu_pct, off: off.api_cpu_pct, on: on.api_cpu_pct } }, null, 2));

    for (const t of normals) {
      const s = on.normal[t].statuses;
      expect(s['429'] ?? 0, `${t} got 429s`).toBe(0);
      expect(Object.entries(s).filter(([k]) => k.startsWith('5') || k === 'network_error').reduce((a, [, v]) => a + v, 0), `${t} got 5xx`).toBe(0);
    }
    for (const p of perTenant) expect(p.limits_on_p99_ms, `${p.tenant}: p99 ${p.limits_on_p99_ms} ms vs baseline ${p.baseline_p99_ms} ms`).toBeLessThanOrEqual(p.baseline_p99_ms * (1 + BOUND));
    expect(floodSustained).toBeGreaterThanOrEqual(FLOOD_RATE * 0.9);
    expect(floodSustained).toBeLessThanOrEqual(FLOOD_RATE * 1.1);
  }, (PHASE_S * 3 + 180) * 1_000);
});
