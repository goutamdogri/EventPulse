import { randomBytes } from 'node:crypto';
import { LimiterUnavailableError, MemoryLimiter } from '@eventpulse/ratelimit';
import type { RateLimiter } from '@eventpulse/ratelimit';
import { parseKeyRing, verifyTicket } from '@eventpulse/realtime-ticket';
import { hashKey } from '@eventpulse/tenant-auth';
import { realtimeConfigFromEnv } from '../config.js';
import { TicketIssuer } from './ticket-issuer.js';

const KEYS = `k1:${randomBytes(32).toString('base64')}`;
const ring = parseKeyRing(KEYS);
const NOW = 1_800_000_000_000;
const cfg = (env: Record<string, string> = {}) => realtimeConfigFromEnv({ REALTIME_TICKET_KEYS: KEYS, ...env });
const auth = 'Bearer ep_test_key_1';

describe('TicketIssuer', () => {
  it('201 with a ticket for the tenant, kh of the presented key, the gateway URLs and expiry', async () => {
    const r = await new TicketIssuer(cfg(), null, () => NOW).issue('acme', auth);
    expect(r.status).toBe(201);
    expect(r.headers['cache-control']).toBe('no-store');
    expect(r.body).toMatchObject({ ws_url: 'ws://localhost:8120/v1/realtime/ws', sse_url: 'http://localhost:8120/v1/realtime/sse', heartbeat_ms: 15000, expires_at: new Date(NOW + 30_000).toISOString() });
    const v = verifyTicket(ring, r.body.ticket, { now: NOW / 1000 });
    expect(v.ok && v.claims).toMatchObject({ tid: 'acme', kh: hashKey('ep_test_key_1').slice(0, 16), exp: NOW / 1000 + 30 });
  });

  it('reserved tenant __probe: 403', async () => {
    const r = await new TicketIssuer(cfg(), null).issue('__probe', auth);
    expect(r).toMatchObject({ status: 403, result: 'forbidden', body: { reason: 'forbidden' } });
  });

  it('REALTIME_TICKET_KEYS unset: 503 realtime_not_configured', async () => {
    const r = await new TicketIssuer(realtimeConfigFromEnv({}), null).issue('acme', auth);
    expect(r).toMatchObject({ status: 503, result: 'not_configured', body: { reason: 'realtime_not_configured' } });
    expect(r.headers['retry-after']).toBe('30');
  });

  it('per-tenant issuance limit: burst then 429 with Retry-After; other tenants unaffected', async () => {
    let t = NOW;
    const lim = new MemoryLimiter('token', { clock: { now: () => t } });
    const issuer = new TicketIssuer(cfg({ TICKET_RATE_PER_S: '2', TICKET_BURST: '3' }), lim, () => t);
    const statuses = [];
    for (let i = 0; i < 4; i++) statuses.push((await issuer.issue('acme', auth)).status);
    expect(statuses).toEqual([201, 201, 201, 429]);
    const denied = await issuer.issue('acme', auth);
    expect(denied).toMatchObject({ status: 429, result: 'rate_limited', body: { reason: 'rate_limited' } });
    expect(Number(denied.headers['retry-after'])).toBeGreaterThanOrEqual(1);
    expect((await issuer.issue('globex', auth)).status).toBe(201);
    t += 600; // 2/s refill: one token back after 500 ms
    expect((await issuer.issue('acme', auth)).status).toBe(201);
  });

  it('TICKET_LIMITER=false: no limit', async () => {
    const lim = new MemoryLimiter('token');
    const issuer = new TicketIssuer(cfg({ TICKET_LIMITER: 'false', TICKET_BURST: '1' }), lim);
    for (let i = 0; i < 5; i++) expect((await issuer.issue('acme', auth)).status).toBe(201);
  });

  it('limiter unavailable (closed policy): 503 limiter_unavailable', async () => {
    const down: RateLimiter = { algorithm: 'token', consume: async () => Promise.reject(new LimiterUnavailableError('conn', 2)), close: async () => {} };
    const r = await new TicketIssuer(cfg(), down).issue('acme', auth);
    expect(r).toMatchObject({ status: 503, result: 'limiter_unavailable', headers: { 'retry-after': '2' } });
  });

  it('an unexpected limiter error propagates (500 by the filter), never a ticket', async () => {
    const broken: RateLimiter = { algorithm: 'token', consume: async () => Promise.reject(new Error('bug')), close: async () => {} };
    await expect(new TicketIssuer(cfg(), broken).issue('acme', auth)).rejects.toThrow('bug');
  });
});

describe('realtimeConfigFromEnv', () => {
  it('defaults', () => {
    const c = realtimeConfigFromEnv({});
    expect(c).toMatchObject({ keys: null, ttlS: 30, limiter: { enabled: true, ratePerS: 2, burst: 10 }, heartbeatMs: 15000 });
    expect(c.limiter.failure.policy).toBe('local');
    expect(c.limiter.redis.commandTimeoutMs).toBe(c.limiter.failure.timeoutMs);
  });

  it.each([
    [{ TICKET_TTL_S: '301' }, /TICKET_TTL_S must be <= 300/],
    [{ TICKET_TTL_S: '1' }, /TICKET_TTL_S must be >= 5/],
    [{ TICKET_RATE_PER_S: '0' }, /TICKET_RATE_PER_S/],
    [{ TICKET_LIMITER_FAILURE_POLICY: 'maybe' }, /TICKET_LIMITER_FAILURE_POLICY/],
    [{ REALTIME_TICKET_KEYS: 'k:short' }, /REALTIME_TICKET_KEYS/],
  ])('rejects %j', (env, msg) => {
    expect(() => realtimeConfigFromEnv(env)).toThrow(msg);
  });
});
