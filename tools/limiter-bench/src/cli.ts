// limiter-bench (S5-F2, step 3b): every limiter under the same deterministic traffic, against the main Redis.
//
//   node tools/limiter-bench/src/cli.ts --algorithms fixed,sliding,token,sliding-log,lease --pattern bursty \
//        --tenants 100 --duration 30s --concurrency 64 [--rate 50 --burst 50 --factor 2 --seed 1]
//        [--nodes 3 --lease-size 10 --lease-ttl-ms 1000] [--redis-url redis://localhost:6379/15] [--out file]
//        [--offset-ms 0]   R1: start this many ms after a wall-clock second (500 = bursts straddle window edges)
//
// Writes docs/generated/limiter-bench/<run>.json (or --out) and prints a Markdown table. Uses database 15 by
// default and deletes every key it created. Exit: 0 done, 1 failed, 64 usage.
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { closeRedis, createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import { PATTERNS } from './patterns.ts';
import type { Pattern } from './patterns.ts';
import { KINDS, bench, table } from './run.ts';
import type { BenchOptions, Kind } from './run.ts';

const REPO = resolve(import.meta.dirname, '../../..');

export function parseDuration(s: string): number {
  const m = s.match(/^(\d+(?:\.\d+)?)(ms|s|m)?$/);
  if (!m) throw new Error(`bad duration "${s}" (500ms, 30s, 2m)`);
  return Math.round(Number(m[1]) * (m[2] === 'ms' ? 1 : m[2] === 'm' ? 60_000 : 1_000));
}

export function parseArgs(argv: readonly string[]): BenchOptions & { redisUrl: string; out?: string } {
  const a = (name: string, d?: string) => {
    const i = argv.indexOf(`--${name}`);
    return i >= 0 ? argv[i + 1] : d;
  };
  const int = (name: string, d: number, min = 1) => {
    const v = Number(a(name, String(d)));
    if (!Number.isFinite(v) || v < min) throw new Error(`--${name} must be a number >= ${min}`);
    return v;
  };
  const algorithms = (a('algorithms', KINDS.join(',')) as string).split(',').map((s) => s.trim()) as Kind[];
  for (const k of algorithms) if (!(KINDS as readonly string[]).includes(k)) throw new Error(`unknown algorithm "${k}" (${KINDS.join(', ')})`);
  const pattern = a('pattern', 'steady') as Pattern;
  if (!(PATTERNS as readonly string[]).includes(pattern)) throw new Error(`unknown pattern "${pattern}" (${PATTERNS.join(', ')})`);
  const rate = int('rate', 50);
  const runId = `lb${new Date().toISOString().replace(/[-:.TZ]/g, '').slice(0, 14)}`;
  return {
    algorithms,
    pattern,
    tenants: Math.floor(int('tenants', 100)),
    durationMs: parseDuration(a('duration', '30s') as string),
    concurrency: Math.floor(int('concurrency', 64)),
    ratePerS: rate,
    burst: Math.floor(int('burst', rate)),
    factor: int('factor', 2, 0.01),
    seed: Math.floor(int('seed', 1, 0)),
    nodes: Math.floor(int('nodes', 3)),
    leaseSize: Math.floor(int('lease-size', 10)),
    leaseTtlMs: Math.floor(int('lease-ttl-ms', 1_000)),
    runId,
    offsetMs: Math.floor(int('offset-ms', 0, 0)),
    redisUrl: a('redis-url', process.env.REDIS_URL || 'redis://localhost:6379/15') as string,
    out: a('out'),
  };
}

/** host:port/db, never credentials. */
export const describeTarget = (url: string) => {
  const u = new URL(url);
  return `${u.hostname}:${u.port || 6379}${u.pathname || '/0'}`;
};

async function main() {
  let o: ReturnType<typeof parseArgs>;
  try {
    o = parseArgs(process.argv.slice(2));
  } catch (e) {
    console.error((e as Error).message);
    process.exit(64);
  }
  const { redisUrl, out, ...options } = o;
  const redis = createRedis(redisConfigFromEnv({ REDIS_URL: redisUrl, REDIS_COMMAND_TIMEOUT_MS: '1000' }), { profile: 'hot', name: 'limiter-bench' });
  try {
    // hot profile = no offline queue: wait for the connection instead of failing the first command
    if (redis.status !== 'ready') await new Promise<void>((ok, fail) => (redis.once('ready', ok), redis.once('end', () => fail(new Error(`cannot connect to ${describeTarget(redisUrl)}`)))));
    const report = await bench(redis, options, describeTarget(redisUrl), (s) => console.error(s));
    const file = out ? resolve(out) : resolve(REPO, 'docs/generated/limiter-bench', `${options.runId}-${options.pattern}.json`);
    mkdirSync(dirname(file), { recursive: true });
    writeFileSync(file, `${JSON.stringify(report, null, 2)}\n`);
    console.log(table(report));
    console.log(`\n${file}`);
  } finally {
    await closeRedis(redis);
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((e) => {
    console.error(e);
    process.exit(1);
  });
}
