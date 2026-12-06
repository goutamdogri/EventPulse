import { createServer, request } from 'node:http';
import type { AddressInfo } from 'node:net';
import { Registry } from '@prometheus-io/client';
import { Lifecycle } from './lifecycle.js';
import { drainHttpServer, hardenHttpServer } from './http.js';
import { applySecretFiles, collectConfigErrors, configError, ConfigError, EX_CONFIG, loadConfigOrExit } from './config.js';
import { cgroupMemoryLimitBytes, heapReport } from './heap.js';

const quiet = () => undefined;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function lc(o: Partial<ConstructorParameters<typeof Lifecycle>[0]> = {}) {
  const exits: number[] = [];
  const logs: string[] = [];
  const l = new Lifecycle({ service: 't', log: (s) => logs.push(s), exit: (c) => exits.push(c), deadlineMs: 2_000, readinessDelayMs: 0, ...o });
  return { l, exits, logs };
}

describe('health state', () => {
  it('starting -> ready -> draining -> stopped; /readyz follows the state and the critical checks', async () => {
    const { l, exits } = lc();
    let kafka = false;
    l.check('kafka', () => kafka).check('cache', () => false, { critical: false });
    expect(l.readiness()).toMatchObject({ ok: false, body: { status: 'starting', state: 'starting' } });
    l.started();
    expect(l.readiness().ok).toBe(false); // kafka down
    kafka = true;
    const r = l.readiness();
    expect(r).toMatchObject({ ok: true, body: { status: 'ready', checks: { kafka: { ok: true, critical: true }, cache: { ok: false, critical: false, detail: 'check returned false' } } } });
    expect(l.liveness().ok).toBe(true);
    await l.shutdown('test');
    expect(l.state).toBe('stopped');
    expect(l.readiness().ok).toBe(false);
    expect(l.liveness().ok).toBe(true);
    expect(exits).toEqual([0]);
  });

  it('/healthz never awaits a check: a hanging background check leaves it answering at once', async () => {
    const { l } = lc();
    l.check('db', () => new Promise<boolean>(() => undefined), { refreshMs: 50, timeoutMs: 200 }).started();
    const server = createServer((req, res) => {
      if (!l.handle(req, res)) res.writeHead(404).end();
    });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as AddressInfo).port;
    const get = (path: string) =>
      new Promise<{ status: number; ms: number; body: any }>((resolve, reject) => {
        const t0 = performance.now();
        request({ host: '127.0.0.1', port, path }, (res) => {
          let b = '';
          res.on('data', (c) => (b += c));
          res.on('end', () => resolve({ status: res.statusCode!, ms: performance.now() - t0, body: JSON.parse(b) }));
        })
          .on('error', reject)
          .end();
      });
    const h = await get('/healthz');
    expect(h.status).toBe(200);
    expect(h.ms).toBeLessThan(10 + 40); // < 10 ms of work; slack for a loaded CI machine's connection setup
    const r1 = await get('/readyz');
    expect(r1.status).toBe(503);
    expect(r1.body.checks.db.detail).toBe('not checked yet');
    await sleep(300);
    const r2 = await get('/readyz');
    expect(r2.body.checks.db).toMatchObject({ ok: false, detail: 'check db timed out after 200 ms' });
    l.dispose();
    server.close();
  });

  it('a background check is cached and refreshed; a sync check returning a promise is a failed check', async () => {
    const { l } = lc();
    let calls = 0;
    l.check('db', async () => ({ ok: ++calls > 0, detail: `call ${calls}` }), { refreshMs: 20 }).check('oops', (() => Promise.resolve(true)) as never).started();
    await l.refresh();
    const before = calls;
    l.readiness();
    l.readiness();
    expect(calls).toBe(before); // /readyz never runs the I/O check itself
    await sleep(70);
    expect(calls).toBeGreaterThan(before);
    expect(l.readiness().body.checks.oops).toMatchObject({ ok: false, detail: expect.stringContaining('refreshMs') });
    l.dispose();
  });
});

describe('shutdown', () => {
  it('readiness flips before the first phase; phases run in order; durations go to ep_shutdown_phase_seconds', async () => {
    const registry = new Registry();
    const { l, exits, logs } = lc({ registry });
    const seen: string[] = [];
    l.check('ok', () => true).started();
    l.onShutdown('drain_http', () => seen.push(`drain:${l.readiness().ok}`))
      .onShutdown('flush', async () => {
        await sleep(20);
        seen.push('flush');
      })
      .onShutdown('disconnect', () => seen.push('disconnect'));
    await l.shutdown('SIGTERM');
    expect(seen).toEqual(['drain:false', 'flush', 'disconnect']);
    expect(exits).toEqual([0]);
    const metrics = await registry.metrics();
    // at least the phase's 20 ms (a loaded machine can take longer; an upper bound made this test flaky)
    expect(metrics).toMatch(/ep_shutdown_phase_seconds\{phase="flush"\} (0\.0[2-9]|0\.[1-9]|[1-9])/);
    expect(logs.some((s) => s.includes('phases: drain_http -> flush -> disconnect'))).toBe(true);
  });

  it('a phase that times out or throws is logged and the next one still runs', async () => {
    const { l, exits, logs } = lc();
    const seen: string[] = [];
    l.onShutdown('stuck', () => new Promise(() => undefined), { timeoutMs: 30 })
      .onShutdown('broken', () => {
        throw new Error('boom');
      })
      .onShutdown('release_lock', () => seen.push('released'));
    await l.shutdown('SIGTERM');
    expect(seen).toEqual(['released']);
    expect(exits).toEqual([0]);
    expect(logs.some((s) => s.includes('phase stuck: phase stuck timed out after 30 ms'))).toBe(true);
    expect(logs.some((s) => s.includes('phase broken: boom'))).toBe(true);
  });

  it('the global deadline exits 1 and no later phase runs', async () => {
    const { l, exits } = lc({ deadlineMs: 50 });
    const seen: string[] = [];
    l.onShutdown('slow', () => sleep(120), { timeoutMs: 1_000 }).onShutdown('after', () => seen.push('after'));
    const p = l.shutdown('SIGTERM');
    await sleep(80);
    expect(exits).toEqual([1]);
    await p;
    expect(seen).toEqual([]);
    expect(exits).toEqual([1]);
  });

  it('the readiness delay runs before the phases; shutdown is idempotent', async () => {
    const { l, exits } = lc({ readinessDelayMs: 40 });
    const t0 = Date.now();
    let at = 0;
    l.onShutdown('p', () => (at = Date.now() - t0));
    await Promise.all([l.shutdown('SIGTERM'), l.shutdown('SIGINT')]);
    expect(at).toBeGreaterThanOrEqual(38);
    expect(exits).toEqual([0]);
  });

  it('a second signal exits at once with 128 + signal', async () => {
    const { l, exits } = lc();
    l.onShutdown('long', () => sleep(200)).installSignalHandlers();
    const before = process.listenerCount('SIGTERM');
    process.emit('SIGTERM', 'SIGTERM');
    await sleep(10);
    process.emit('SIGTERM', 'SIGTERM');
    expect(exits).toEqual([143]);
    await sleep(250);
    expect(exits).toEqual([143, 0]);
    for (const sig of ['SIGTERM', 'SIGINT'] as const) process.removeAllListeners(sig);
    expect(before).toBeGreaterThan(0);
  });
});

describe('drainHttpServer', () => {
  it('in-flight requests finish with Connection: close, new connections are refused, keep-alive is cut', async () => {
    const server = hardenHttpServer(
      createServer((_req, res) => {
        setTimeout(() => res.end('done'), 80);
      }),
    );
    expect(server.keepAliveTimeout).toBe(65_000);
    expect(server.headersTimeout).toBeGreaterThan(server.keepAliveTimeout);
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as AddressInfo).port;
    const inflight = new Promise<{ body: string; connection?: string }>((resolve, reject) => {
      request({ host: '127.0.0.1', port, path: '/', agent: false, headers: { connection: 'keep-alive' } }, (res) => {
        let b = '';
        res.on('data', (c) => (b += c));
        res.on('end', () => resolve({ body: b, connection: res.headers.connection }));
      })
        .on('error', reject)
        .end();
    });
    await sleep(20);
    const drained = drainHttpServer(server, 1_000);
    const r = await inflight;
    expect(r.body).toBe('done');
    await drained;
    expect(server.listening).toBe(false);
    await expect(
      new Promise((resolve, reject) => request({ host: '127.0.0.1', port, path: '/', agent: false }, resolve).on('error', reject).end()),
    ).rejects.toThrow(/ECONNREFUSED/);
  });
});

describe('config errors', () => {
  it('outside a collection configError throws (libraries and unit tests unchanged)', () => {
    expect(() => configError('X must be set')).toThrow(ConfigError);
  });

  it('collects every error instead of stopping at the first', () => {
    const r = collectConfigErrors(() => {
      configError('A is required');
      configError('B must be an integer');
      return { ok: true };
    });
    expect(r).toEqual({ errors: ['A is required', 'B must be an integer'] });
    expect(collectConfigErrors(() => 42)).toEqual({ value: 42 });
  });

  it('a TypeError caused by an earlier recorded error is not reported on top of it; a plain error alone is', () => {
    const r = collectConfigErrors(() => {
      const url = configError('DATABASE_URL is required') as unknown as string;
      return url.length; // undefined.length: a consequence
    });
    expect(r).toEqual({ errors: ['DATABASE_URL is required'] });
    expect(collectConfigErrors(() => {
      throw new Error('legacy throw');
    })).toEqual({ errors: ['legacy throw'] });
    // a validator's own throw after recorded errors is still reported (WEBHOOK_SECRET_KEY after DATABASE_URL)
    expect(collectConfigErrors(() => {
      configError('DATABASE_URL is required');
      throw new Error('WEBHOOK_SECRET_KEY must be 32 bytes');
    })).toEqual({ errors: ['DATABASE_URL is required', 'WEBHOOK_SECRET_KEY must be 32 bytes'] });
  });

  it('loadConfigOrExit prints every error and exits 78', () => {
    const out: string[] = [];
    const exit = vi.fn((c: number) => {
      throw new Error(`exit ${c}`);
    }) as unknown as (c: number) => never;
    expect(() =>
      loadConfigOrExit('svc', () => {
        configError('DATABASE_URL is required');
        configError('PORT must be an integer');
        return 1;
      }, { env: {}, exit, error: (s) => out.push(s) }),
    ).toThrow('exit 78');
    expect(EX_CONFIG).toBe(78);
    expect(out[0]).toContain('configuration errors (2), exiting 78');
    expect(out[0]).toContain('  - DATABASE_URL is required\n  - PORT must be an integer');
  });

  it('*_FILE secrets: the file content becomes the variable; both set, or an unreadable file, is an error', () => {
    const env: Record<string, string | undefined> = { DATABASE_URL_FILE: '/run/secrets/db', ADMIN_API_KEY: 'a', ADMIN_API_KEY_FILE: '/x', BAD_FILE: '/missing' };
    const files: Record<string, string> = { '/run/secrets/db': 'postgres://u:p@h/db\n' };
    const errors = applySecretFiles(env, (p) => {
      if (!(p in files)) throw Object.assign(new Error('nope'), { code: 'ENOENT' });
      return files[p];
    });
    expect(env.DATABASE_URL).toBe('postgres://u:p@h/db');
    expect(errors).toEqual(['ADMIN_API_KEY and ADMIN_API_KEY_FILE are both set: use one', 'BAD_FILE: cannot read /missing (ENOENT)']);
  });

  it('a setting that is itself a path (REDIS_RINGS_FILE) is not a secret file: REDIS_RINGS stays unset', () => {
    const env: Record<string, string | undefined> = { REDIS_RINGS_FILE: '/etc/eventpulse/rings.json' };
    const errors = applySecretFiles(env, () => '{"rings":{}}');
    expect(errors).toEqual([]);
    expect(env.REDIS_RINGS).toBeUndefined();
    expect(env.REDIS_RINGS_FILE).toBe('/etc/eventpulse/rings.json');
  });
});

describe('heap report', () => {
  it('ratio and warning above 85% of the memory limit', () => {
    const MiB = 1048576;
    expect(heapReport('s', { heapLimitBytes: 384 * MiB, memoryLimitBytes: 512 * MiB })).toMatchObject({ heapLimitMb: 384, memoryLimitMb: 512, ratio: 0.75, warn: false });
    const w = heapReport('s', { heapLimitBytes: 2048 * MiB, memoryLimitBytes: 512 * MiB });
    expect(w.warn).toBe(true);
    expect(w.line).toContain('--max-old-space-size=384');
    expect(heapReport('s', { heapLimitBytes: 100 * MiB, memoryLimitBytes: null })).toMatchObject({ memoryLimitMb: null, warn: false });
  });

  it('cgroup v2 then v1; "max" and the v1 unlimited value are no limit', () => {
    expect(cgroupMemoryLimitBytes((p) => (p.endsWith('memory.max') ? '536870912\n' : ''))).toBe(536870912);
    expect(cgroupMemoryLimitBytes((p) => (p.endsWith('memory.max') ? 'max' : ''))).toBeNull();
    expect(cgroupMemoryLimitBytes((p) => {
      if (p.endsWith('memory.max')) throw new Error('ENOENT');
      return '9223372036854771712';
    })).toBeNull();
  });
});

void quiet;
