import { request } from 'node:http';
import { loadConfig } from './config.js';
import { Gateway } from './gateway.js';
import { createLogger } from './log.js';

const lines: string[] = [];
const log = createLogger('test', 'debug', (l) => lines.push(l));

function newGateway(env: Record<string, string> = {}) {
  return new Gateway(loadConfig({ PORT: '0', GW_INSTANCE_ID: 'gw-test', ...env }), log);
}

async function get(port: number, path: string) {
  const r = await fetch(`http://127.0.0.1:${port}${path}`);
  const text = await r.text();
  return { status: r.status, text, body: r.headers.get('content-type')?.includes('json') ? JSON.parse(text) : null };
}

describe('Gateway lifecycle (step 0)', () => {
  let gw: Gateway;
  let port: number;

  beforeEach(async () => {
    gw = newGateway();
    port = await gw.start();
  });
  afterEach(async () => {
    await gw.stop('test');
  });

  it('healthz 200, readyz 200 (warm-up is a no-op in step 0), 404 elsewhere', async () => {
    expect((await get(port, '/healthz')).status).toBe(200);
    const ready = await get(port, '/readyz');
    expect(ready.status).toBe(200);
    expect(ready.body).toMatchObject({ status: 'ready', draining: false, checks: { warmup: true } });
    expect((await get(port, '/nope')).status).toBe(404);
  });

  it('readyz 503 while a check fails, and when the check throws', async () => {
    let ok = false;
    gw.readiness.register('kafka', () => ok);
    expect((await get(port, '/readyz')).body).toMatchObject({ status: 'not_ready', checks: { kafka: false } });
    ok = true;
    expect((await get(port, '/readyz')).status).toBe(200);
    gw.readiness.register('redis', () => {
      throw new Error('down');
    });
    expect((await get(port, '/readyz')).status).toBe(503);
  });

  it('metrics expose build info, readiness, draining and the default collectors', async () => {
    await get(port, '/readyz');
    const m = await get(port, '/metrics');
    expect(m.text).toMatch(/ep_gw_build_info\{gateway="gw-test",version="[^"]+",protocol="1"\} 1/);
    expect(m.text).toMatch(/^ep_gw_ready 1$/m);
    expect(m.text).toMatch(/^ep_gw_draining 0$/m);
    expect(m.text).toContain('process_resident_memory_bytes');
  });

  it('debug/stats has instance, boot and memory', async () => {
    const s = (await get(port, '/debug/stats')).body;
    expect(s).toMatchObject({ instance: 'gw-test', boot: gw.boot, readiness: { ready: true } });
    expect(s.memory.rss).toBeGreaterThan(0);
  });

  it('rejects methods other than GET/HEAD', async () => {
    expect((await fetch(`http://127.0.0.1:${port}/healthz`, { method: 'POST' })).status).toBe(405);
  });

  it('logs are one JSON object per line with service and instance', () => {
    const l = JSON.parse(lines.find((x) => x.includes('"listening"'))!);
    expect(l).toMatchObject({ level: 'info', service: 'realtime-gateway', instance: 'test', msg: 'listening' });
  });
});

describe('Gateway shutdown (step 0)', () => {
  it('stop: draining at once (readyz 503 for a request in flight), then the port is closed', async () => {
    const gw = newGateway();
    const port = await gw.start();
    const stopped = gw.stop('SIGTERM');
    expect(gw.draining).toBe(true);
    expect((await gw.readiness.evaluate()).ready).toBe(false);
    await stopped;
    await expect(fetch(`http://127.0.0.1:${port}/healthz`)).rejects.toThrow();
    expect(gw.stop('again')).toBe(stopped); // idempotent
  });

  it('a connection that stays open cannot hold the process beyond GW_SHUTDOWN_TIMEOUT_MS', async () => {
    const gw = newGateway({ GW_SHUTDOWN_TIMEOUT_MS: '1000' });
    const port = await gw.start();
    // A request whose body never ends keeps its connection busy (not idle), like a stream will.
    const req = request({ host: '127.0.0.1', port, path: '/healthz', method: 'GET', headers: { 'content-length': '100' } });
    req.on('error', () => {});
    req.write('x');
    await new Promise((r) => setTimeout(r, 100));
    const t0 = Date.now();
    await gw.stop('SIGTERM');
    const took = Date.now() - t0;
    expect(took).toBeGreaterThanOrEqual(900);
    expect(took).toBeLessThan(3000);
    req.destroy();
  });
});
