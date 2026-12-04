// S5-F10 (step 7): what a denied request costs this node. The limits middleware is called directly (no HTTP stack)
// for a tenant whose bucket is empty: authentication (cached resolver), limits, the bucket (in-memory twin) and
// the pre-serialized 429. The plan's bound: p99 < 0.5 ms locally. Heap growth per denial is reported, not asserted
// (V8 allocation is not observable reliably from a test without --expose-gc).
import { EventEmitter } from 'node:events';
import { Registry } from '@prometheus-io/client';
import { MemoryLimiter } from '@eventpulse/ratelimit';
import { StaticKeyResolver } from '@eventpulse/tenant-auth';
import { LimitMetrics } from './limit-metrics.js';
import { limitsMiddleware } from './limits.middleware.js';

class FakeRes extends EventEmitter {
  statusCode = 200;
  headersSent = false;
  setHeader() {}
  writeHead(s: number) {
    this.statusCode = s;
    return this;
  }
  end() {
    this.emit('finish');
    this.emit('close');
  }
}

it('a denied request costs < 0.5 ms (p99) on the node', async () => {
  const mw = limitsMiddleware({
    resolver: new StaticKeyResolver(new Map([['k1', 't1']])),
    limitsOf: async () => ({ rate_per_s: 0.001, burst: 1, max_payload_bytes: 4_096, max_inflight: 64 }),
    unknownTenant: 'reject',
    limiter: new MemoryLimiter('token'),
    enabled: true,
    bodyLimitBytes: 4_096,
    metrics: new LimitMetrics(new Registry()),
  });
  const req: any = { method: 'POST', path: '/v1/events', headers: { authorization: 'Bearer k1', 'content-length': '100' } };
  let nexts = 0;
  const run = async () => {
    const res = new FakeRes();
    await mw(req, res as any, () => nexts++);
    return res.statusCode;
  };
  expect(await run()).toBe(200); // the one token
  for (let i = 0; i < 2_000; i++) await run(); // warm up (JIT)
  const N = 20_000;
  const ns: number[] = new Array(N);
  const heap0 = process.memoryUsage().heapUsed;
  for (let i = 0; i < N; i++) {
    const t0 = process.hrtime.bigint();
    const s = await run();
    ns[i] = Number(process.hrtime.bigint() - t0);
    if (s !== 429) throw new Error(`expected 429, got ${s}`);
  }
  const heapPerDenial = (process.memoryUsage().heapUsed - heap0) / N;
  ns.sort((a, b) => a - b);
  const p = (q: number) => ns[Math.min(N - 1, Math.ceil(q * N) - 1)] / 1e6;
  console.log(`denied path: p50 ${p(0.5).toFixed(4)} ms, p99 ${p(0.99).toFixed(4)} ms, max ${(ns[N - 1] / 1e6).toFixed(3)} ms, heap ~${heapPerDenial.toFixed(0)} B/denial (incl. the fake response)`);
  expect(nexts).toBe(1);
  expect(p(0.99)).toBeLessThan(0.5);
});
