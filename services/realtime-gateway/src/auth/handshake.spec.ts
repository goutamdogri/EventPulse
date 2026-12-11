import { RESERVED_TENANTS as TENANT_AUTH_RESERVED } from '@eventpulse/tenant-auth';
import { parseKeyRing, signTicket } from '@eventpulse/realtime-ticket';
import { loadConfig } from '../config.js';
import { TEST_KEYS, TEST_KH, testEnv, ticketFor } from '../testing.js';
import { Handshake, RESERVED_TENANTS } from './handshake.js';
import { MemoryReplayGuard } from './replay-guard.js';

const NOW = 1_800_000_000_000;

function setup(env: Record<string, string> = {}, open = { size: 0, perTenant: {} as Record<string, number> }) {
  let t = NOW;
  let draining = false;
  const replay = new MemoryReplayGuard(() => t);
  const h = new Handshake(loadConfig(testEnv(env)), replay, { get size() { return open.size; }, countFor: (x) => open.perTenant[x] ?? 0 }, () => draining, () => t);
  return {
    h,
    replay,
    open,
    tick: (ms: number) => (t += ms),
    drain: () => (draining = true),
    ticket: (tenant = 'acme', o = {}) => ticketFor(tenant, { now: Math.floor(t / 1000), ...o }),
    admit: (ticket: string | null, o: { origin?: string; ip?: string } = {}) => h.admit({ origin: o.origin, ip: o.ip ?? '10.0.0.1', ticket }),
  };
}

const result = (a: Awaited<ReturnType<Handshake['admit']>>) => (a.ok ? 'ok' : a.result);

describe('Handshake', () => {
  it('a valid ticket is admitted with its claims; the slot is held until released', async () => {
    const s = setup();
    const a = await s.admit(s.ticket());
    expect(a.ok && a.claims).toMatchObject({ tid: 'acme', kh: TEST_KH });
    expect(a.ok && a.replayChecked).toBe(true);
    expect(s.h.stats().pending).toBe(1);
    if (a.ok) {
      a.release();
      a.release(); // idempotent
    }
    expect(s.h.stats().pending).toBe(0);
  });

  it('single use: the same ticket twice -> replayed (401)', async () => {
    const s = setup();
    const t = s.ticket();
    expect(result(await s.admit(t))).toBe('ok');
    expect(await s.admit(t)).toMatchObject({ ok: false, result: 'replayed', status: 401 });
  });

  it('TICKET_SINGLE_USE=false (dev only): the same ticket twice is admitted', async () => {
    const s = setup({ TICKET_SINGLE_USE: 'false' });
    const t = s.ticket();
    expect(result(await s.admit(t))).toBe('ok');
    expect(result(await s.admit(t))).toBe('ok');
  });

  it('ticket problems -> 401 bad_ticket or expired; never a detail of which', async () => {
    const s = setup();
    expect(await s.admit(null)).toMatchObject({ result: 'bad_ticket', status: 401 });
    expect(await s.admit('rt1.garbage.x')).toMatchObject({ result: 'bad_ticket', status: 401 });
    const otherRing = parseKeyRing(`zz:${Buffer.alloc(32, 7).toString('base64')}`);
    expect(result(await s.admit(signTicket(otherRing, { tenant: 'acme', kh: TEST_KH, ttlS: 30, now: NOW / 1000 }).token))).toBe('bad_ticket'); // unknown kid
    expect(result(await s.admit(s.ticket('acme', { aud: 'realtime-session' })))).toBe('bad_ticket');
    const t = s.ticket();
    s.tick(31_000);
    expect(await s.admit(t)).toMatchObject({ result: 'expired', status: 401 });
    expect(result(await s.admit(s.ticket('acme', { now: NOW / 1000 + 120 })))).toBe('expired'); // iat in the future
  });

  it('reserved tenant (__probe) -> 403, and the list matches packages/tenant-auth', async () => {
    expect(RESERVED_TENANTS).toEqual(TENANT_AUTH_RESERVED);
    const s = setup();
    expect(await s.admit(s.ticket('__probe'))).toMatchObject({ result: 'forbidden', status: 403 });
  });

  it('Origin: allowed, not allowed (403), absent (non-browser: allowed), * (dev)', async () => {
    const s = setup();
    expect(result(await s.admit(s.ticket(), { origin: 'http://localhost:5173' }))).toBe('ok');
    expect(result(await s.admit(s.ticket(), { origin: 'HTTP://LOCALHOST:5173/' }))).toBe('ok');
    expect(await s.admit(s.ticket(), { origin: 'https://evil.example' })).toMatchObject({ result: 'origin', status: 403 });
    expect(result(await s.admit(s.ticket()))).toBe('ok');
    const any = setup({ CORS_ORIGINS: '*' });
    expect(result(await any.admit(any.ticket(), { origin: 'https://anything.example' }))).toBe('ok');
  });

  it('a refused origin does not spend the ticket', async () => {
    const s = setup();
    const t = s.ticket();
    expect(result(await s.admit(t, { origin: 'https://evil.example' }))).toBe('origin');
    expect(result(await s.admit(t))).toBe('ok');
  });

  it('per-IP rate -> 429 rate_ip with Retry-After, other IPs unaffected', async () => {
    const s = setup({ GW_CONNECT_RATE_PER_IP: '1', GW_CONNECT_BURST_PER_IP: '2' });
    expect(result(await s.admit(s.ticket(), { ip: 'a' }))).toBe('ok');
    expect(result(await s.admit(s.ticket(), { ip: 'a' }))).toBe('ok');
    expect(await s.admit(s.ticket(), { ip: 'a' })).toMatchObject({ result: 'rate_ip', status: 429, retryAfterS: 1 });
    expect(result(await s.admit(s.ticket(), { ip: 'b' }))).toBe('ok');
    // Checked before the ticket: a flood of garbage from one IP is cut off without verifying anything.
    expect(result(await s.admit('garbage', { ip: 'a' }))).toBe('rate_ip');
  });

  it('per-tenant rate -> 429 rate_tenant, other tenants unaffected', async () => {
    const s = setup({ GW_CONNECT_RATE_PER_TENANT: '1', GW_CONNECT_BURST_PER_TENANT: '2' });
    expect(result(await s.admit(s.ticket(), { ip: '1' }))).toBe('ok');
    expect(result(await s.admit(s.ticket(), { ip: '2' }))).toBe('ok');
    expect(await s.admit(s.ticket(), { ip: '3' })).toMatchObject({ result: 'rate_tenant', status: 429 });
    expect(result(await s.admit(s.ticket('globex'), { ip: '4' }))).toBe('ok');
  });

  it('per-tenant cap counts open sessions AND admissions in flight', async () => {
    const s = setup({ GW_MAX_CONN_PER_TENANT: '3' }, { size: 2, perTenant: { acme: 2 } });
    const a = await s.admit(s.ticket()); // 2 open + this one pending = 3
    expect(a.ok).toBe(true);
    expect(await s.admit(s.ticket())).toMatchObject({ result: 'tenant_connections', status: 429 });
    if (a.ok) a.release();
    expect(result(await s.admit(s.ticket()))).toBe('ok');
  });

  it('concurrent handshakes cannot overshoot the per-tenant cap while Redis is awaited', async () => {
    const s = setup({ GW_MAX_CONN_PER_TENANT: '5' });
    const rs = await Promise.all(Array.from({ length: 10 }, (_, i) => s.admit(s.ticket(), { ip: `ip${i}` })));
    expect(rs.filter((r) => r.ok)).toHaveLength(5);
    expect(rs.filter((r) => !r.ok && r.result === 'tenant_connections')).toHaveLength(5);
  });

  it('node cap -> 503 node_full', async () => {
    const s = setup({ GW_MAX_CONNECTIONS: '2' }, { size: 2, perTenant: {} });
    expect(await s.admit(s.ticket())).toMatchObject({ result: 'node_full', status: 503 });
  });

  it('draining -> 503 draining', async () => {
    const s = setup();
    s.drain();
    expect(await s.admit(s.ticket())).toMatchObject({ result: 'draining', status: 503 });
  });

  it('Redis down: closed policy -> 503 redis_down (in memory the refused claim never lands; Redis may still apply a timed-out SET, see handshake.ts); open policy -> admitted unchecked', async () => {
    const closed = setup();
    closed.replay.down = true;
    const t = closed.ticket();
    expect(await closed.admit(t)).toMatchObject({ result: 'redis_down', status: 503 });
    expect(closed.h.stats().pending).toBe(0);
    closed.replay.down = false;
    expect(result(await closed.admit(t))).toBe('ok');

    const open = setup({ TICKET_REPLAY_POLICY: 'open' });
    open.replay.down = true;
    const a = await open.admit(open.ticket());
    expect(a.ok && a.replayChecked).toBe(false);
  });

  it('the claim outlives the ticket (cannot be replayed just before it expires)', async () => {
    const s = setup();
    const t = s.ticket();
    expect(result(await s.admit(t))).toBe('ok');
    s.tick(29_000);
    expect(result(await s.admit(t))).toBe('replayed');
  });

  it('key-ring rotation: tickets of the previous kid still verify', async () => {
    const prev = parseKeyRing(TEST_KEYS);
    const newer = `t2:${Buffer.alloc(32, 9).toString('base64')},${TEST_KEYS}`;
    const s = setup({ REALTIME_TICKET_KEYS: newer });
    expect(result(await s.admit(signTicket(prev, { tenant: 'acme', kh: TEST_KH, ttlS: 30, now: NOW / 1000 }).token))).toBe('ok');
  });
});
