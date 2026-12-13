import { hostname } from 'node:os';
import { loadConfig } from './config.js';
import { TEST_KEYS } from './testing.js';

const K = { REALTIME_TICKET_KEYS: TEST_KEYS };

describe('realtime-gateway config', () => {
  it('defaults', () => {
    const c = loadConfig(K);
    expect(c).toMatchObject({ port: 8120, instanceId: hostname(), shutdownTimeoutMs: 25_000, logLevel: 'info', production: false });
    expect(c.tickets).toMatchObject({ skewS: 5, singleUse: true, replayPolicy: 'closed' });
    expect(c.tickets.keys.current).toBe('t1');
    expect(c.corsOrigins).toEqual(['http://localhost:5173', 'http://localhost:8080']);
    expect(c.windows).toEqual(['1m', '5m_s1m', '1h']);
    expect(c).toMatchObject({ rateHz: 4, heartbeatMs: 15_000, maxSessionAgeMs: 3_600_000, tenantLabelMax: 100 });
    expect(c.limits).toEqual({
      maxConnections: 5000,
      maxConnPerTenant: 50,
      connectPerTenant: { ratePerS: 5, burst: 20 },
      connectPerIp: { ratePerS: 10, burst: 30 },
      maxSubsPerConn: 20,
      maxClientFrameBytes: 4096,
      clientMsg: { ratePerS: 20, burst: 40 },
    });
    expect(c.revocation).toMatchObject({ enabled: true, topic: 'config.changed', registry: { url: 'http://localhost:8081' } });
    expect(c.revocation.kafka.clientId).toBe(`realtime-gateway-${hostname()}`);
    expect(c.redis.mode).toBe('standalone');
    expect(c.windowSpecs).toEqual([
      { name: '1m', sizeMs: 60_000, slideMs: 60_000, retain: 60 },
      { name: '5m_s1m', sizeMs: 300_000, slideMs: 60_000, retain: 60 },
      { name: '1h', sizeMs: 3_600_000, slideMs: 3_600_000, retain: 24 },
    ]);
    expect(c.source).toEqual({ topic: 'aggregates.out', horizonMs: 25 * 3_600_000, batch: 500, maxTypesPerTenant: 200 });
  });

  it('step 2 variables', () => {
    const c = loadConfig({ ...K, GW_WINDOWS: '1m,1h', GW_RETAIN_1M: '10', GW_RETAIN_1H: '2', AGGREGATES_TOPIC: 'agg', GW_SOURCE_BATCH: '50', GW_MAX_TYPES_PER_TENANT: '5' });
    expect(c.windowSpecs.map((w) => [w.name, w.retain])).toEqual([['1m', 10], ['1h', 2]]);
    expect(c.source).toEqual({ topic: 'agg', horizonMs: 3 * 3_600_000, batch: 50, maxTypesPerTenant: 5 });
    expect(loadConfig({ ...K, GW_WARMUP_HORIZON_MS: '1000' }).source.horizonMs).toBe(1000);
  });

  it('reads every documented variable', () => {
    const c = loadConfig({
      ...K,
      PORT: '8121',
      GW_INSTANCE_ID: 'gw-2',
      GW_SHUTDOWN_TIMEOUT_MS: '5000',
      GW_DRAIN_GRACE_MS: '1000',
      GW_DRAIN_MS: '2500',
      GW_TRUSTED_PROXIES: '172.16.0.0/12, 127.0.0.1',
      LOG_LEVEL: 'debug',
      NODE_ENV: 'production',
      TICKET_SKEW_S: '2',
      TICKET_REPLAY_POLICY: 'open',
      CORS_ORIGINS: 'https://App.example.com/',
      GW_WINDOWS: '1m',
      GW_RATE_HZ: '2',
      GW_HEARTBEAT_MS: '5000',
      GW_MAX_SESSION_AGE_MS: '60000',
      GW_MAX_CONNECTIONS: '10',
      GW_MAX_CONN_PER_TENANT: '3',
      GW_CONNECT_RATE_PER_TENANT: '1',
      GW_CONNECT_BURST_PER_TENANT: '2',
      GW_CONNECT_RATE_PER_IP: '0.5',
      GW_CONNECT_BURST_PER_IP: '4',
      GW_MAX_SUBS_PER_CONN: '5',
      GW_MAX_CLIENT_FRAME_BYTES: '1024',
      GW_CLIENT_MSG_RATE: '3',
      GW_CLIENT_MSG_BURST: '6',
      TENANT_LABEL_MAX: '7',
      GW_REVOCATION: 'off',
      CONFIG_TOPIC: 'cfg',
    });
    expect(c).toMatchObject({ port: 8121, instanceId: 'gw-2', shutdownTimeoutMs: 5000, logLevel: 'debug', production: true });
    expect(c.tickets).toMatchObject({ skewS: 2, replayPolicy: 'open' });
    expect(c.corsOrigins).toEqual(['https://app.example.com']);
    expect(c).toMatchObject({ windows: ['1m'], rateHz: 2, heartbeatMs: 5000, maxSessionAgeMs: 60000, tenantLabelMax: 7 });
    expect(c.limits).toEqual({
      maxConnections: 10,
      maxConnPerTenant: 3,
      connectPerTenant: { ratePerS: 1, burst: 2 },
      connectPerIp: { ratePerS: 0.5, burst: 4 },
      maxSubsPerConn: 5,
      maxClientFrameBytes: 1024,
      clientMsg: { ratePerS: 3, burst: 6 },
    });
    expect(c.revocation).toMatchObject({ enabled: false, topic: 'cfg' });
    expect(c.drain).toEqual({ graceMs: 1000, windowMs: 2500 });
    expect(c.trustedProxies).toEqual(['172.16.0.0/12', '127.0.0.1/32']);
  });

  it('step 8 defaults: drain 5 s grace + 10 s window inside the 25 s shutdown timeout, no trusted proxy', () => {
    const c = loadConfig(K);
    expect(c.drain).toEqual({ graceMs: 5000, windowMs: 10000 });
    expect(c.trustedProxies).toEqual([]);
  });

  it.each([
    [{}, /REALTIME_TICKET_KEYS is required/],
    [{ ...K, PORT: 'abc' }, /PORT must be a number/],
    [{ ...K, PORT: '70000' }, /PORT must be <= 65535/],
    [{ ...K, PORT: '-1' }, /PORT must be >= 0/],
    [{ ...K, GW_INSTANCE_ID: 'bad id' }, /GW_INSTANCE_ID/],
    [{ ...K, GW_SHUTDOWN_TIMEOUT_MS: '10' }, /GW_SHUTDOWN_TIMEOUT_MS must be >= 1000/],
    [{ ...K, LOG_LEVEL: 'loud' }, /LOG_LEVEL must be one of/],
    [{ REALTIME_TICKET_KEYS: 'k:c2hvcnQ=' }, /REALTIME_TICKET_KEYS/],
    [{ ...K, TICKET_REPLAY_POLICY: 'maybe' }, /TICKET_REPLAY_POLICY/],
    [{ ...K, GW_MAX_CLIENT_FRAME_BYTES: '8192' }, /GW_MAX_CLIENT_FRAME_BYTES must be <= 4096/],
    [{ ...K, GW_CLIENT_MSG_RATE: '0' }, /GW_CLIENT_MSG_RATE must be > 0/],
    [{ ...K, GW_MAX_SUBS_PER_CONN: '0' }, /GW_MAX_SUBS_PER_CONN/],
    [{ ...K, GW_REVOCATION: 'maybe' }, /GW_REVOCATION/],
    [{ ...K, GW_WINDOWS: '1m,10s' }, /GW_WINDOWS: unknown window spec "10s"/],
    [{ ...K, GW_RETAIN_1M: '0' }, /GW_RETAIN_1M must be >= 1/],
    [{ ...K, GW_RETAIN_5M_S1M: '20000' }, /GW_RETAIN_5M_S1M must be <= 10000/],
    [{ ...K, NODE_ENV: 'production', TICKET_SINGLE_USE: 'false' }, /TICKET_SINGLE_USE=false is a dev-only knob/],
    [{ ...K, NODE_ENV: 'production', CORS_ORIGINS: '*' }, /CORS_ORIGINS=\* is dev only/],
    [{ ...K, GW_SHUTDOWN_TIMEOUT_MS: '10000' }, /GW_DRAIN_GRACE_MS \+ GW_DRAIN_MS \+ 1000 must be <= GW_SHUTDOWN_TIMEOUT_MS/],
    [{ ...K, GW_TRUSTED_PROXIES: 'edge' }, /GW_TRUSTED_PROXIES/],
    [{ ...K, GW_MAX_CELLS_PER_FRAME: '5' }, /GW_MAX_CELLS_PER_FRAME must be >= 10/],
    [{ ...K, GW_MAX_CELLS_PER_FRAME: '20000' }, /GW_MAX_CELLS_PER_FRAME must be <= 10000/],
    [{ ...K, GW_USAGE: 'maybe' }, /GW_USAGE/],
    [{ ...K, GW_USAGE_WINDOW_S: '5' }, /GW_USAGE_WINDOW_S must be >= 10/],
    [{ ...K, GW_USAGE_WINDOW_S: '7200' }, /GW_USAGE_WINDOW_S must be <= 3600/],
    [{ ...K, GW_PERMESSAGE_DEFLATE: 'gzip' }, /GW_PERMESSAGE_DEFLATE/],
    [{ ...K, NODE_ENV: 'production', GW_SYNTHETIC_TOPIC: 'aggregates.synthetic' }, /GW_SYNTHETIC_TOPIC is a dev-only knob/],
  ])('fails fast with the variable name: %j', (env, msg) => {
    expect(() => loadConfig(env)).toThrow(msg);
  });

  it('step 9 variables: payload bounds, deflate, synthetic input', () => {
    expect(loadConfig(K)).toMatchObject({ maxCellsPerFrame: 500, permessageDeflate: false, syntheticTopic: null });
    expect(loadConfig({ ...K, GW_MAX_CELLS_PER_FRAME: '50', GW_PERMESSAGE_DEFLATE: 'on', GW_SYNTHETIC_TOPIC: 'aggregates.synthetic' })).toMatchObject({
      maxCellsPerFrame: 50,
      permessageDeflate: true,
      syntheticTopic: 'aggregates.synthetic',
    });
  });

  it('step 10 variables: usage channel', () => {
    expect(loadConfig(K).usage).toEqual({ enabled: true, windowS: 120 });
    expect(loadConfig({ ...K, GW_USAGE: 'off', GW_USAGE_WINDOW_S: '300' }).usage).toEqual({ enabled: false, windowS: 300 });
  });

  it('never echoes a secret in a config error', () => {
    const secret = 'c2VjcmV0LXNlY3JldA';
    expect(() => loadConfig({ REALTIME_TICKET_KEYS: `k:${secret}` })).toThrow();
    try {
      loadConfig({ REALTIME_TICKET_KEYS: `k:${secret}` });
    } catch (e) {
      expect((e as Error).message).not.toContain(secret);
    }
  });

  it('step 3 variables: rate and tick', () => {
    expect(loadConfig(K)).toMatchObject({ rateHz: 4, tickMs: 25 });
    expect(loadConfig({ ...K, GW_RATE_HZ: '0.5', GW_TICK_MS: '10' })).toMatchObject({ rateHz: 0.5, tickMs: 10 });
    expect(loadConfig({ ...K, GW_RATE_HZ: '0' }).rateHz).toBe(0);
    expect(() => loadConfig({ ...K, GW_RATE_HZ: '0.1' })).toThrow(/0 \(no throttle\) or >= 0.2/);
    expect(() => loadConfig({ ...K, GW_RATE_HZ: '0', NODE_ENV: 'production' })).toThrow(/dev-only knob \(experiment U1\)/);
    expect(() => loadConfig({ ...K, GW_TICK_MS: '5000' })).toThrow(/GW_TICK_MS must be <= 1000/);
  });

  it('step 4 variables: backpressure', () => {
    expect(loadConfig(K).backpressure).toEqual({ enabled: true, highBytes: 1_048_576, lowBytes: 262_144, hardBytes: 4_194_304, graceMs: 10_000, pendingMaxCells: 10_000, totalMaxBytes: 268_435_456 });
    const c = loadConfig({ ...K, GW_BACKPRESSURE: 'off', GW_BUFFER_HIGH: '2000', GW_BUFFER_LOW: '1000', GW_BUFFER_HARD: '3000', GW_SLOW_GRACE_MS: '500', GW_PENDING_MAX_CELLS: '7', GW_TOTAL_BUFFER_MAX: '9000' });
    expect(c.backpressure).toEqual({ enabled: false, highBytes: 2000, lowBytes: 1000, hardBytes: 3000, graceMs: 500, pendingMaxCells: 7, totalMaxBytes: 9000 });
    expect(() => loadConfig({ ...K, GW_BUFFER_LOW: '2000000' })).toThrow(/GW_BUFFER_LOW < GW_BUFFER_HIGH < GW_BUFFER_HARD/);
    expect(() => loadConfig({ ...K, GW_BUFFER_HARD: '1000' })).toThrow(/GW_BUFFER_LOW < GW_BUFFER_HIGH < GW_BUFFER_HARD/);
    expect(() => loadConfig({ ...K, GW_BACKPRESSURE: 'off', NODE_ENV: 'production' })).toThrow(/dev-only knob \(experiment U2\)/);
    expect(() => loadConfig({ ...K, GW_BACKPRESSURE: 'maybe' })).toThrow();
  });

  it('step 5 variables: resume, resync, SSE session cookie', () => {
    const d = loadConfig(K);
    expect(d.resume).toEqual({ enabled: true, ttlMs: 30_000, frames: 64, ringBytes: 262_144, maxBytes: 67_108_864 });
    expect(d.resyncMinIntervalMs).toBe(2_000);
    expect(d.sseSession).toEqual({ ttlS: 900, cookieSecure: false });
    const c = loadConfig({ ...K, GW_RESUME: 'off', GW_RESUME_TTL_MS: '5000', GW_RESUME_FRAMES: '8', GW_RESUME_RING_BYTES: '4096', GW_RESUME_MAX_BYTES: '1048576', GW_RESYNC_MIN_INTERVAL_MS: '0', GW_SSE_SESSION_TTL_S: '60', GW_COOKIE_SECURE: '1' });
    expect(c.resume).toEqual({ enabled: false, ttlMs: 5_000, frames: 8, ringBytes: 4_096, maxBytes: 1_048_576 });
    expect(c.resyncMinIntervalMs).toBe(0);
    expect(c.sseSession).toEqual({ ttlS: 60, cookieSecure: true });
    expect(() => loadConfig({ ...K, GW_COOKIE_SECURE: 'yes' })).toThrow();
    expect(() => loadConfig({ ...K, GW_RESUME_TTL_MS: '10' })).toThrow();
  });

  it('step 6 variables: pipeline status, status frames, idle, freshness', () => {
    const d = loadConfig(K);
    expect(d.pipeline).toEqual({ staleMs: 15_000, lagMax: 1_000, statusIntervalMs: 5_000, subIdleMs: 30_000 });
    expect(d.freshness).toEqual({ url: 'http://localhost:8050', key: undefined, pollMs: 10_000, timeoutMs: 2_000 });
    const c = loadConfig({ ...K, GW_PIPELINE_STALE_MS: '6000', GW_PIPELINE_LAG_MAX: '50', GW_STATUS_INTERVAL_MS: '1000', GW_SUB_IDLE_MS: '2000', GW_QUERY_API_URL: 'http://q:1', GW_QUERY_API_KEY: 'k', GW_FRESHNESS_POLL_MS: '2000' });
    expect(c.pipeline).toEqual({ staleMs: 6_000, lagMax: 50, statusIntervalMs: 1_000, subIdleMs: 2_000 });
    expect(c.freshness).toMatchObject({ url: 'http://q:1', key: 'k', pollMs: 2_000 });
    expect(() => loadConfig({ ...K, GW_QUERY_API_URL: 'not a url' })).toThrow(/GW_QUERY_API_URL/);
    expect(() => loadConfig({ ...K, GW_PIPELINE_STALE_MS: '10' })).toThrow();
  });

  it('dev-only knobs are accepted outside production', () => {
    expect(loadConfig({ ...K, TICKET_SINGLE_USE: 'false', CORS_ORIGINS: '*' })).toMatchObject({ tickets: { singleUse: false }, corsOrigins: ['*'] });
  });
});
