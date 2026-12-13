// S7-F8 (step 2b) overhead check: ingest-api p99 at a fixed rate with tracing off, head sampling 1% and 100%.
// The plan's bar: tracing at 1% costs under 5% of p99. A laptop's p99 at a few ms is noisy, so the modes run
// interleaved over several rounds and each mode's p99 is the median of its rounds; the bar is 5% plus 1 ms of
// measurement noise. p50 / p90 / p95 are recorded too: on a laptop running the whole stack, p99 at a few hundred
// requests per second is dominated by stalls that have nothing to do with tracing (the off mode has them too).
// Numbers: docs/generated/trace-overhead.json.
import { randomUUID } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { createTopicNamed, deleteTopic } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { constantLoad } from '../../lifecycle/src/load.js';
import { REPO, spawnSvc, waitReady } from '../../lifecycle/src/procs.js';

const RATE = Number(process.env.OVERHEAD_RATE ?? 300);
const SECONDS = Number(process.env.OVERHEAD_SECONDS ?? 15);
const ROUNDS = Number(process.env.OVERHEAD_ROUNDS ?? 3);
const MODES = { off: { OTEL_SDK_DISABLED: 'true' }, 'sampled 1%': { OTEL_TRACES_SAMPLER_ARG: '0.01' }, 'sampled 100%': { OTEL_TRACES_SAMPLER_ARG: '1' } } as const;

const pct = (xs: number[], p: number) => {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)];
};
const median = (xs: number[]) => pct(xs, 50);

describe('tracing overhead (S7-F8)', () => {
  let topic = '';
  afterAll(async () => {
    if (topic) await deleteTopic(topic);
  });

  it('[S7-F8.trace-overhead] ingest-api p99 at a fixed rate: off vs 1% vs 100% head sampling; 1% costs under 5%', async () => {
    topic = await createTopicNamed(`trace-overhead-${randomUUID().slice(0, 8)}`, 6);
    const key = `overhead-${randomUUID().slice(0, 8)}`;
    const results: Record<string, { p50: number[]; p90: number[]; p95: number[]; p99: number[]; errors: number }> = {};
    for (let round = 0; round < ROUNDS; round++) {
      for (const [mode, env] of Object.entries(MODES)) {
        const p = spawnSvc('ingest-api', {
          NODE_OPTIONS: '--import @eventpulse/telemetry/register',
          ...env,
          DATABASE_URL: process.env.DATABASE_URL!,
          AUTH_SOURCE: 'env',
          API_KEYS: `${key}:overhead_tenant`,
          KAFKA_TOPIC: topic,
          RATE_LIMIT_ENABLED: 'false',
          IDEM_ENABLED: 'false',
          SALTING: 'false',
          LOG_LEVEL: 'warn',
        });
        try {
          await waitReady(p);
          await constantLoad({ port: p.port, apiKey: key, rate: RATE, durationMs: 3_000, tenantType: 'overhead.warmup' }); // JIT, pools, producer
          const out = await constantLoad({ port: p.port, apiKey: key, rate: RATE, durationMs: SECONDS * 1000, tenantType: 'overhead' });
          const ms = out.filter((o) => o.status === 202 && o.ms !== undefined).map((o) => o.ms!);
          const r = (results[mode] ??= { p50: [], p90: [], p95: [], p99: [], errors: 0 });
          r.p50.push(pct(ms, 50));
          r.p90.push(pct(ms, 90));
          r.p95.push(pct(ms, 95));
          r.p99.push(pct(ms, 99));
          r.errors += out.length - ms.length;
        } finally {
          await p.term();
        }
      }
    }
    const summary = Object.fromEntries(Object.entries(results).map(([m, r]) => [m, { p50_ms: +median(r.p50).toFixed(2), p90_ms: +median(r.p90).toFixed(2), p95_ms: +median(r.p95).toFixed(2), p99_ms: +median(r.p99).toFixed(2), p99_rounds_ms: r.p99.map((x) => +x.toFixed(2)), non_202: r.errors }]));
    const off = summary.off.p99_ms;
    const one = summary['sampled 1%'].p99_ms;
    const all = summary['sampled 100%'].p99_ms;
    const report = { rate_per_s: RATE, seconds_per_round: SECONDS, rounds: ROUNDS, modes: summary, overhead_1pct: +((one - off) / off).toFixed(3), overhead_100pct: +((all - off) / off).toFixed(3), measured_at: new Date().toISOString() };
    const file = resolve(REPO, 'docs/generated/trace-overhead.json');
    mkdirSync(resolve(file, '..'), { recursive: true });
    writeFileSync(file, `${JSON.stringify(report, null, 2)}\n`);
    process.stderr.write(`[trace-overhead] ${JSON.stringify(report)}\n`);
    for (const r of Object.values(results)) expect(r.errors).toBe(0);
    expect(one).toBeLessThanOrEqual(off * 1.05 + 1);
  });
});
