// One bench run: every requested limiter in turn, the same arrivals, against one Redis.
import { performance } from 'node:perf_hooks';
import { setTimeout as sleep } from 'node:timers/promises';
import { ALGORITHMS, LeaseLimiter, RedisLeaseSource, RedisLimiter } from '@eventpulse/ratelimit';
import type { Algorithm, LimitSpec, RateLimiter } from '@eventpulse/ratelimit';
import type { Redis } from '@eventpulse/redis';
import { schedule } from './patterns.ts';
import type { Arrival, Pattern } from './patterns.ts';
import { delta, memoryPerTenant, snapshot } from './redis-stats.ts';
import type { CommandDelta } from './redis-stats.ts';
import { accuracy, percentile } from './stats.ts';
import type { Accuracy, Sent } from './stats.ts';

export const KINDS = [...ALGORITHMS, 'lease'] as const;
export type Kind = Algorithm | 'lease';

export interface BenchOptions {
  algorithms: Kind[];
  pattern: Pattern;
  tenants: number;
  durationMs: number;
  concurrency: number;
  ratePerS: number;
  burst: number;
  factor: number;
  seed: number;
  /** Lease limiter: simulated API nodes (requests spread round robin), lease size, lease TTL. */
  nodes: number;
  leaseSize: number;
  leaseTtlMs: number;
  runId: string;
  /** R1: shift the pattern this many ms past the wall-clock second, so bursts straddle the windows' edges (default 0 = aligned). */
  offsetMs?: number;
}

export interface AlgorithmResult {
  algorithm: Kind;
  requests: number;
  durationMs: number;
  accuracy: Accuracy;
  redis: { scriptsPerRequest: number; commandsPerRequest: number; cpuMsPer1kRequests: number; byCommand: CommandDelta['byCommand'] };
  memory: { bytesPerTenant: number; keysPerTenant: number; sampled: number };
  latencyMs: { p50: number; p99: number; p999: number; max: number };
  /** How late requests left vs their schedule (a large value means the bench, not the limiter, was the bottleneck). */
  scheduleLagMs: { p50: number; p99: number };
  lease?: LeaseLimiter['stats'];
}

const r3 = (n: number) => Number(n.toFixed(3));

function limitersFor(kind: Kind, redis: Redis, o: BenchOptions): { pick: (i: number) => RateLimiter; leases: LeaseLimiter[] } {
  if (kind === 'lease') {
    const leases = Array.from({ length: o.nodes }, () => new LeaseLimiter({ source: new RedisLeaseSource(redis), size: o.leaseSize, ttlMs: o.leaseTtlMs }));
    return { pick: (i) => leases[i % leases.length], leases };
  }
  const one = new RedisLimiter(kind, redis);
  return { pick: () => one, leases: [] };
}

export async function runKind(kind: Kind, arrivals: readonly Arrival[], redis: Redis, o: BenchOptions): Promise<AlgorithmResult> {
  const spec: LimitSpec = { ratePerS: o.ratePerS, burst: o.burst, windowMs: 1_000 };
  const tenantName = (t: number) => `${o.runId}-${kind}-t${t}`;
  const { pick, leases } = limitersFor(kind, redis, o);
  await pick(0).consume(`${o.runId}-${kind}-warmup`, spec); // loads the script: NOSCRIPT is not part of the numbers
  // Start on a wall-clock second, so `boundary` bursts land on the scripts' window edges (Redis TIME ~ this clock).
  // offsetMs (R1) moves the start off the edge: with 500 a 1 s burst of `bursty` covers the end of one window and the
  // start of the next, the case where a fixed window admits up to 2 x its limit.
  const start = Math.ceil(Date.now() / 1_000) * 1_000 + 1_000 + (o.offsetMs ?? 0);
  await sleep(start - Date.now());
  const before = await snapshot(redis);
  const sent: Sent[] = new Array(arrivals.length);
  const latency: number[] = new Array(arrivals.length);
  const lag: number[] = new Array(arrivals.length);
  let next = 0;
  const worker = async () => {
    for (;;) {
      const i = next++;
      if (i >= arrivals.length) return;
      const a = arrivals[i];
      const wait = start + a.at - Date.now();
      if (wait > 1) await sleep(wait);
      const at = Date.now() - start;
      const t0 = performance.now();
      const d = await pick(i).consume(tenantName(a.tenant), spec);
      latency[i] = performance.now() - t0;
      lag[i] = Math.max(0, at - a.at);
      sent[i] = { tenant: a.tenant, at, allowed: d.allowed };
    }
  };
  await Promise.all(Array.from({ length: o.concurrency }, worker));
  const durationMs = Date.now() - start;
  const after = await snapshot(redis);
  const d = delta(before, after);
  const memory = await memoryPerTenant(redis, Array.from({ length: o.tenants }, (_, t) => tenantName(t)));
  latency.sort((a, b) => a - b);
  lag.sort((a, b) => a - b);
  const n = arrivals.length || 1;
  const leaseStats = leases.length
    ? leases.map((l) => l.stats).reduce((s, x) => {
        for (const k of Object.keys(s) as (keyof typeof s)[]) s[k] += x[k];
        return s;
      }, { requests: 0, leaseCalls: 0, granted: 0, localHits: 0, localDenials: 0, expired: 0 })
    : undefined;
  return {
    algorithm: kind,
    requests: arrivals.length,
    durationMs,
    accuracy: accuracy(sent, spec),
    redis: { scriptsPerRequest: r3(d.scripts / n), commandsPerRequest: r3(d.commands / n), cpuMsPer1kRequests: r3((d.cpuSeconds * 1_000_000) / n), byCommand: d.byCommand },
    memory: { bytesPerTenant: memory.bytes, keysPerTenant: memory.keys, sampled: memory.sampled },
    latencyMs: { p50: r3(percentile(latency, 50)), p99: r3(percentile(latency, 99)), p999: r3(percentile(latency, 99.9)), max: r3(latency.at(-1) ?? 0) },
    scheduleLagMs: { p50: percentile(lag, 50), p99: percentile(lag, 99) },
    ...(leaseStats ? { lease: leaseStats } : {}),
  };
}

/** Delete every key a run created (SCAN by its run id; the hash tags start with it). */
export async function cleanup(redis: Redis, runId: string): Promise<number> {
  let cursor = '0';
  let n = 0;
  do {
    const [next, keys] = await redis.scan(cursor, 'MATCH', `rl:*\\{${runId}-*`, 'COUNT', 1_000);
    cursor = next;
    if (keys.length) n += await redis.del(...keys);
  } while (cursor !== '0');
  return n;
}

export interface BenchReport {
  run: string;
  startedAt: string;
  options: BenchOptions;
  redis: { version: string; target: string };
  results: AlgorithmResult[];
}

export async function bench(redis: Redis, o: BenchOptions, target: string, log: (s: string) => void = () => undefined): Promise<BenchReport> {
  const startedAt = new Date().toISOString();
  const arrivals = schedule({ pattern: o.pattern, tenants: o.tenants, durationMs: o.durationMs, ratePerS: o.ratePerS, factor: o.factor, seed: o.seed });
  const version = (await redis.info('server')).match(/^redis_version:(\S+)/m)?.[1] ?? '?';
  const results: AlgorithmResult[] = [];
  try {
    for (const kind of o.algorithms) {
      log(`[limiter-bench] ${kind}: ${arrivals.length} requests, ${o.pattern}, ${o.tenants} tenants, ${o.durationMs} ms`);
      results.push(await runKind(kind, arrivals, redis, o));
    }
  } finally {
    await cleanup(redis, o.runId);
  }
  return { run: o.runId, startedAt, options: o, redis: { version, target }, results };
}

/** The Markdown table printed after a run. */
export function table(r: BenchReport): string {
  const head = '| algorithm | requests | admitted | vs sliding log | vs token bucket | max in 1 s (rate ' + r.options.ratePerS + ') | scripts / req | cmds / req | bytes / tenant | p50 ms | p99 ms | p999 ms | Redis CPU ms / 1k req |';
  const sep = '|' + ' --- |'.repeat(13);
  const rows = r.results.map((x) =>
    [
      x.algorithm,
      x.requests,
      x.accuracy.admitted,
      `${(x.accuracy.errorVsSlidingLog * 100).toFixed(1)} %`,
      `${(x.accuracy.errorVsTokenBucket * 100).toFixed(1)} %`,
      x.accuracy.maxIn1s,
      x.redis.scriptsPerRequest,
      x.redis.commandsPerRequest,
      x.memory.bytesPerTenant,
      x.latencyMs.p50,
      x.latencyMs.p99,
      x.latencyMs.p999,
      x.redis.cpuMsPer1kRequests,
    ].join(' | '),
  );
  return [head, sep, ...rows.map((s) => `| ${s} |`)].join('\n');
}
