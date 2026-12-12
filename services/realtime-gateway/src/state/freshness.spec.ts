import { FreshnessClient } from './freshness.js';

const CFG = { url: 'http://query-api.test/', key: 'k', pollMs: 10_000, timeoutMs: 100 };
const body = (o: Record<string, unknown> = {}) => ({ enabled: true, paths: { processor: { p50_s: 1.2, p99_s: 3.4, samples: 10 }, mv: { p50_s: 9, p99_s: 9 } }, ...o });

function setup(responses: (() => Promise<Response>)[]) {
  let now = 0;
  const calls: { url: string; auth: string | null }[] = [];
  const results: string[] = [];
  const fetchFn = (async (url: string, init: RequestInit) => {
    calls.push({ url, auth: new Headers(init.headers).get('authorization') });
    return responses.shift()!();
  }) as unknown as typeof fetch;
  const c = new FreshnessClient(CFG, { onFetch: (r) => results.push(r) }, () => now, fetchFn);
  return { c, calls, results, advance: (ms: number) => (now += ms) };
}
const ok = (b: unknown) => () => Promise.resolve(new Response(JSON.stringify(b), { status: 200 }));

describe('FreshnessClient', () => {
  it('takes the processor path p50 / p99 from GET /v1/freshness with the key', async () => {
    const { c, calls } = setup([ok(body())]);
    expect(await c.poll()).toBe('ok');
    expect(calls).toEqual([{ url: 'http://query-api.test/v1/freshness', auth: 'Bearer k' }]);
    expect(c.current()).toEqual({ p50_s: 1.2, p99_s: 3.4 });
  });

  it('a failed fetch -> null at once (never the old number as current)', async () => {
    const { c, results } = setup([ok(body()), () => Promise.reject(new Error('ECONNREFUSED')), () => Promise.resolve(new Response('no', { status: 503 }))]);
    await c.poll();
    await c.poll();
    expect(c.current()).toBeNull();
    await c.poll();
    expect(c.current()).toBeNull();
    expect(results).toEqual(['ok', 'error', 'error']);
  });

  it('a cached value older than 3 polls -> null', async () => {
    const { c, advance } = setup([ok(body())]);
    await c.poll();
    advance(30_000);
    expect(c.current()).not.toBeNull();
    advance(1);
    expect(c.current()).toBeNull();
  });

  it('prober disabled, or no samples yet -> nulls, not zeros', async () => {
    const { c } = setup([ok(body({ enabled: false })), ok(body({ paths: { processor: { p50_s: null, p99_s: null } } }))]);
    expect(await c.poll()).toBe('error');
    expect(c.current()).toBeNull();
    await c.poll();
    expect(c.current()).toEqual({ p50_s: null, p99_s: null });
  });

  it('no key -> disabled, never fetches', async () => {
    const c = new FreshnessClient({ ...CFG, key: undefined }, {}, Date.now, (() => { throw new Error('fetched'); }) as unknown as typeof fetch);
    expect(c.enabled).toBe(false);
    expect(await c.poll()).toBe('disabled');
    expect(c.current()).toBeNull();
  });
});
