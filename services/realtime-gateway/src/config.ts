// realtime-gateway env (Stage 9). Every variable of the service is documented here, added by the step that uses it
// (docs/plans/stage-9-server-build-plan.md). Parsed and validated once at startup: a bad value stops the process with
// the variable's name (cloud-readiness rule 1). Secrets are never logged.
//
// Step 0 (lifecycle):
//   PORT                     HTTP: /healthz /readyz /metrics /debug/stats, /v1/realtime/ws, /v1/realtime/sse (8120)
//   GW_INSTANCE_ID           instance identity in logs, metrics and the Kafka client id (default: the hostname; a pod
//                            name in Kubernetes)
//   GW_SHUTDOWN_TIMEOUT_MS   SIGTERM -> exit within this, connections or not (25000; keep it below the pod's
//                            terminationGracePeriodSeconds)
//   LOG_LEVEL                debug | info | warn | error (info)
//   NODE_ENV                 production refuses the dev-only knobs (TICKET_SINGLE_USE=false, CORS_ORIGINS=*)
//
// Step 1 (S9-F5: tickets, authorization, limits):
//   REALTIME_TICKET_KEYS     REQUIRED. kid:<base64 secret>[,kid:<base64 secret>...]: the same ring as query-api's
//                            (it signs, we verify); the first key also signs the SSE session cookie (step 5)
//   TICKET_SKEW_S            allowed clock skew on the ticket's iat (5)
//   TICKET_SINGLE_USE        true: a ticket opens ONE connection (SET NX rt:jti:{jti} on the main Redis). false is a
//                            dev-only knob for experiment U9 (refused in production)
//   TICKET_REPLAY_POLICY     closed (default): Redis down -> new connections 503 (open ones are unaffected) | open:
//                            accept without the single-use check (counted)
//   REDIS_*                  the main Redis ("ep-main"), packages/redis redisConfigFromEnv
//   CORS_ORIGINS             browser origins allowed to connect (http://localhost:5173,http://localhost:8080). A
//                            request without Origin (non-browser client) is allowed; "*" allows any (dev only)
//   GW_WINDOWS               window specs a subscription may name (1m,5m_s1m,1h)
//   GW_RATE_HZ               server maximum update frames per second per subscription, sent in hello (4). A client
//                            asks for less with max_hz (clamped to [0.2, GW_RATE_HZ]). 0 = no throttle: every
//                            change sent at once (dev / experiment U1 only, refused with NODE_ENV=production)
//   GW_BACKPRESSURE          on (default) | off: always send, never pause or close (dev / experiment U2 only, refused
//                            with NODE_ENV=production)
//   GW_BUFFER_HIGH           bytes queued for one connection above which it is paused (1048576)
//   GW_BUFFER_LOW            a paused connection resumes below this (262144)
//   GW_BUFFER_HARD           above this the connection is terminated at once (4194304)
//   GW_SLOW_GRACE_MS         paused longer than this -> error slow + close 4009 (10000)
//   GW_PENDING_MAX_CELLS     pending cells per subscription while paused; above it -> fresh snapshot on resume (10000)
//   GW_TOTAL_BUFFER_MAX      bytes queued over all connections; above it the largest buffers are closed (268435456)
//   GW_RESUME                on (default) | off: a closed connection's subscriptions are kept for resume
//   GW_RESUME_TTL_MS         how long a closed connection's subscriptions are kept (30000)
//   GW_RESUME_FRAMES         frames kept per subscription for replay (64)
//   GW_RESUME_RING_BYTES     bytes kept per subscription for replay, whichever limit comes first (262144)
//   GW_RESUME_MAX_BYTES      all detached sessions together; above it the oldest are dropped (67108864)
//   GW_RESYNC_MIN_INTERVAL_MS  client resync requests per subscription at most every (2000): error resync_limited
//   GW_SSE_SESSION_TTL_S     SSE session cookie (ep_rt) lifetime, sliding, never past GW_MAX_SESSION_AGE_MS (900)
//   GW_COOKIE_SECURE         1: the cookie gets Secure (behind TLS). Default 1 with NODE_ENV=production, else 0
//   GW_PIPELINE_STALE_MS     no pipeline probe aggregate for longer -> status stalled (15000)
//   GW_PIPELINE_LAG_MAX      the gateway's own consumer lag (records) at or above which status is lagging (1000)
//   GW_STATUS_INTERVAL_MS    status frame to every connection at least this often (5000)
//   GW_SUB_IDLE_MS           a subscription without a data frame for this long, pipeline live -> `idle` once (30000)
//   GW_QUERY_API_URL         query-api, for GET /v1/freshness (http://localhost:8050)
//   GW_QUERY_API_KEY         an API key query-api accepts (dev: the __probe key); empty -> freshness null in status
//   GW_FRESHNESS_POLL_MS     freshness fetch interval (10000)
//   GW_TICK_MS               scheduler tick (25): due groups are flushed on the next tick, so frames are up to one
//                            tick late and spread over the period (1 to 1000)
//   GW_HEARTBEAT_MS          WS ping / SSE comment interval; no pong for 2x -> the connection is dead (15000)
//   GW_MAX_SESSION_AGE_MS    a session is closed with 4012 reauth after this (3600000)
//   GW_MAX_CONNECTIONS       per node (5000): beyond it the handshake is 503 node_full
//   GW_MAX_CONN_PER_TENANT   per tenant per node (50): 429 tenant_connections
//   GW_CONNECT_RATE_PER_TENANT / GW_CONNECT_BURST_PER_TENANT   handshakes per tenant per node (5/s, burst 20): 429
//   GW_CONNECT_RATE_PER_IP / GW_CONNECT_BURST_PER_IP           handshakes per client IP per node (10/s, burst 30): 429
//   GW_MAX_SUBS_PER_CONN     subscriptions per connection (20): error limit
//   GW_MAX_CLIENT_FRAME_BYTES  largest client frame (4096, never above the protocol's): close 1009
//   GW_CLIENT_MSG_RATE / GW_CLIENT_MSG_BURST   client frames per connection (20/s, burst 40): error limit; 3 breaches
//                            in 10 s -> close 4008
//   TENANT_LABEL_MAX         distinct tenant label values on per-tenant metrics before "__other__" (100)
//   GW_REVOCATION            on (default) | off: consume config.changed (own group per node) and close the connections
//                            of a revoked API key with 4010
//   CONFIG_TOPIC / KAFKA_* / SCHEMA_REGISTRY_URL   that consumer (config.changed, localhost brokers, :8081)
//
// Step 2 (S9-F1: data path):
//   AGGREGATES_TOPIC         the processor's output (aggregates.out), read whole by every instance (no group)
//   GW_RETAIN_<SPEC>         windows kept per (tenant, spec, type): GW_RETAIN_1M (60 = 1 h), GW_RETAIN_5M_S1M (60
//                            slides = 1 h), GW_RETAIN_1H (24 = 1 day). Snapshots carry exactly these windows
//   GW_WARMUP_HORIZON_MS     how far back the start replay reads (default: the longest retained span of any spec plus
//                            its window size, 25 h with the defaults). Readiness waits for it
//   GW_MAX_TYPES_PER_TENANT  event types kept per (tenant, spec) (200); more are dropped, snapshots say truncated
//   GW_SOURCE_BATCH          records per consume call (500)
//
// Step 7 (S9-F7: alerts channel, top-N):
//   GW_ALERTS                on (default) | off: read alerts.changed (from the beginning, every partition) for the
//                            `alerts` channel; off = alerts snapshots are empty and readiness does not wait for it
//   GW_ALERTS_TOPIC          alerts.changed
//   GW_ALERT_RECENT_MS       how long a RESOLVED alert stays in `alerts` snapshots (3600000 = 1 h)
//
// Step 8 (S9-F6: two instances behind the edge, graceful drain):
//   GW_DRAIN_GRACE_MS        SIGTERM -> /readyz 503 and new connections refused (503 draining, before the ticket is
//                            spent: the edge retries them elsewhere) at once; open connections are left alone this long,
//                            so the edge's health check (2 s x 2 failures) marks the instance down before any of them
//                            reconnects (5000)
//   GW_DRAIN_MS              then every connection gets `goaway` and is closed (1012) at a random moment of this
//                            window, so the other instances see a ramp of reconnects, not a wall (10000).
//                            GW_DRAIN_GRACE_MS + GW_DRAIN_MS + 1000 must fit in GW_SHUTDOWN_TIMEOUT_MS
//   GW_TRUSTED_PROXIES       CIDRs whose X-Forwarded-For is believed (comma list; default none). From such a peer the
//                            client IP of the per-IP connect limit is the LAST X-Forwarded-For entry (the one the edge
//                            appended: one trusted hop). Compose: 172.16.0.0/12 (Envoy reaches the host from a Docker
//                            network)
//
// Step 10 (S9-F10: demo scenarios):
//   GW_USAGE                 on (default) | off: the `usage` channel reads ingest-api's daily usage counters
//                            (usage:{tenant}:<yyyymmdd> on the main Redis, REDIS_*) once per second for the tenants that
//                            have a usage subscriber on this instance; off = usage snapshots are empty, nothing is read
//   GW_USAGE_WINDOW_S        seconds a usage snapshot covers (120, 10-3600)
//
// Step 9 (S9-F9: performance budget):
//   GW_MAX_CELLS_PER_FRAME   most cells in one update frame (500, 10-10000): a bigger change is split across the group's
//                            next slots in key order (latest-wins, seq contiguous); pending state after a pause goes out
//                            in frames of this size back to back
//   GW_PERMESSAGE_DEFLATE    off (default) | on: WebSocket permessage-deflate for frames of 1 KB or more, no server
//                            context takeover (no per-connection zlib window kept). CPU for bytes: docs/perf-budget.md
//   GW_SYNTHETIC_TOPIC       dev only (refused with NODE_ENV=production): a second aggregates topic, written by
//                            tools/agg-flood, read like aggregates.out but only for tenants named synthetic-*; with it
//                            set, aggregates.out records of synthetic-* tenants are dropped, so the two never mix

import { isIP } from 'node:net';
import { hostname } from 'node:os';
import { TOPIC_ALERTS_CHANGED, envBool, envEnum, envInt, envList, envNum, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import type { Env, KafkaClientConfig } from '@eventpulse/kafka-config';
import { DEFAULT_HEARTBEAT_MS, DEFAULT_RATE_HZ, MAX_CLIENT_FRAME_BYTES } from '@eventpulse/realtime-protocol';
import { parseKeyRing } from '@eventpulse/realtime-ticket';
import type { KeyRing } from '@eventpulse/realtime-ticket';
import { WINDOW_SPECS } from '@eventpulse/windowing';
import { redisConfigFromEnv } from '@eventpulse/redis';
import type { RedisConfig } from '@eventpulse/redis';

export const LOG_LEVELS = ['debug', 'info', 'warn', 'error'] as const;
export type LogLevel = (typeof LOG_LEVELS)[number];

export interface Rate {
  ratePerS: number;
  burst: number;
}

export interface WindowConfig {
  name: string;
  sizeMs: number;
  slideMs: number;
  retain: number;
}

const DEFAULT_RETAIN: Record<string, number> = { '1m': 60, '5m_s1m': 60, '1h': 24 };

export interface GatewayConfig {
  port: number;
  instanceId: string;
  shutdownTimeoutMs: number;
  logLevel: LogLevel;
  production: boolean;
  tickets: { keys: KeyRing; skewS: number; singleUse: boolean; replayPolicy: 'closed' | 'open' };
  redis: RedisConfig;
  /** Lowercased; ['*'] = any. */
  corsOrigins: string[];
  windows: string[];
  /** The specs of `windows`, with retention. */
  windowSpecs: WindowConfig[];
  source: { topic: string; horizonMs: number; batch: number; maxTypesPerTenant: number };
  alerts: { enabled: boolean; topic: string; recentMs: number };
  /** Step 10: the usage channel. */
  usage: { enabled: boolean; windowS: number };
  /** Step 8: SIGTERM drain. */
  drain: { graceMs: number; windowMs: number };
  /** Step 8: CIDRs whose X-Forwarded-For is believed (normalized "addr/prefix"). */
  trustedProxies: string[];
  /** Step 9: payload bounds, deflate, the synthetic input (null = off). */
  maxCellsPerFrame: number;
  permessageDeflate: boolean;
  syntheticTopic: string | null;
  rateHz: number;
  tickMs: number;
  resume: { enabled: boolean; ttlMs: number; frames: number; ringBytes: number; maxBytes: number };
  pipeline: { staleMs: number; lagMax: number; statusIntervalMs: number; subIdleMs: number };
  freshness: { url: string; key: string | undefined; pollMs: number; timeoutMs: number };
  resyncMinIntervalMs: number;
  sseSession: { ttlS: number; cookieSecure: boolean };
  backpressure: { enabled: boolean; highBytes: number; lowBytes: number; hardBytes: number; graceMs: number; pendingMaxCells: number; totalMaxBytes: number };
  heartbeatMs: number;
  maxSessionAgeMs: number;
  limits: {
    maxConnections: number;
    maxConnPerTenant: number;
    connectPerTenant: Rate;
    connectPerIp: Rate;
    maxSubsPerConn: number;
    maxClientFrameBytes: number;
    clientMsg: Rate;
  };
  tenantLabelMax: number;
  revocation: { enabled: boolean; topic: string; kafka: KafkaClientConfig; registry: { url: string; timeoutMs: number } };
}

const INSTANCE_ID = /^[A-Za-z0-9._-]{1,64}$/;

function rate(env: Env, rateKey: string, burstKey: string, defRate: number, defBurst: number): Rate {
  const ratePerS = envNum(env, rateKey, defRate);
  if (!(ratePerS > 0)) throw new Error(`${rateKey} must be > 0, got ${ratePerS}`);
  return { ratePerS, burst: envInt(env, burstKey, defBurst, 1) };
}

export function loadConfig(env: Env = process.env): GatewayConfig {
  const instanceId = env.GW_INSTANCE_ID || hostname();
  if (!INSTANCE_ID.test(instanceId)) throw new Error(`GW_INSTANCE_ID must be 1-64 of A-Z a-z 0-9 . _ -, got "${instanceId}"`);
  const port = envInt(env, 'PORT', 8120, 0);
  if (port > 65535) throw new Error(`PORT must be <= 65535, got ${port}`);
  const production = env.NODE_ENV === 'production';

  if (!env.REALTIME_TICKET_KEYS) throw new Error('REALTIME_TICKET_KEYS is required (the same key ring as query-api)');
  const keys = parseKeyRing(env.REALTIME_TICKET_KEYS);
  const singleUse = envBool(env, 'TICKET_SINGLE_USE', true);
  if (!singleUse && production) throw new Error('TICKET_SINGLE_USE=false is a dev-only knob (experiment U9), refused with NODE_ENV=production');

  const corsOrigins = envList(env, 'CORS_ORIGINS', ['http://localhost:5173', 'http://localhost:8080']).map((o) => o.toLowerCase().replace(/\/$/, ''));
  if (corsOrigins.includes('*') && production) throw new Error('CORS_ORIGINS=* is dev only, refused with NODE_ENV=production');

  const windows = envList(env, 'GW_WINDOWS', ['1m', '5m_s1m', '1h']);
  const windowSpecs = windows.map((w) => {
    const spec = (WINDOW_SPECS as Record<string, { sizeMs: number; slideMs: number } | undefined>)[w];
    if (!spec) throw new Error(`GW_WINDOWS: unknown window spec "${w}" (known: ${Object.keys(WINDOW_SPECS).join(', ')})`);
    const key = `GW_RETAIN_${w.toUpperCase().replace(/[^A-Z0-9]/g, '_')}`;
    const retain = envInt(env, key, DEFAULT_RETAIN[w] ?? 60, 1);
    if (retain > 10_000) throw new Error(`${key} must be <= 10000, got ${retain}`);
    return { name: w, sizeMs: spec.sizeMs, slideMs: spec.slideMs, retain };
  });
  const defaultHorizon = Math.max(...windowSpecs.map((w) => w.retain * w.slideMs + w.sizeMs));

  const maxClientFrameBytes = envInt(env, 'GW_MAX_CLIENT_FRAME_BYTES', MAX_CLIENT_FRAME_BYTES, 256);
  if (maxClientFrameBytes > MAX_CLIENT_FRAME_BYTES) throw new Error(`GW_MAX_CLIENT_FRAME_BYTES must be <= ${MAX_CLIENT_FRAME_BYTES} (the protocol limit), got ${maxClientFrameBytes}`);
  const rateHz = envNum(env, 'GW_RATE_HZ', DEFAULT_RATE_HZ);
  if (!(rateHz >= 0)) throw new Error(`GW_RATE_HZ must be >= 0, got ${rateHz}`);
  if (rateHz > 0 && rateHz < 0.2) throw new Error(`GW_RATE_HZ must be 0 (no throttle) or >= 0.2, got ${rateHz}`);
  if (rateHz === 0 && production) throw new Error('GW_RATE_HZ=0 (no throttle) is a dev-only knob (experiment U1), refused with NODE_ENV=production');
  const bpEnabled = envEnum(env, 'GW_BACKPRESSURE', ['on', 'off'] as const, 'on') === 'on';
  if (!bpEnabled && production) throw new Error('GW_BACKPRESSURE=off is a dev-only knob (experiment U2), refused with NODE_ENV=production');
  const backpressure = {
    enabled: bpEnabled,
    highBytes: envInt(env, 'GW_BUFFER_HIGH', 1_048_576, 1),
    lowBytes: envInt(env, 'GW_BUFFER_LOW', 262_144, 0),
    hardBytes: envInt(env, 'GW_BUFFER_HARD', 4_194_304, 1),
    graceMs: envInt(env, 'GW_SLOW_GRACE_MS', 10_000, 1),
    pendingMaxCells: envInt(env, 'GW_PENDING_MAX_CELLS', 10_000, 1),
    totalMaxBytes: envInt(env, 'GW_TOTAL_BUFFER_MAX', 268_435_456, 1),
  };
  if (!(backpressure.lowBytes < backpressure.highBytes && backpressure.highBytes < backpressure.hardBytes)) {
    throw new Error(`need GW_BUFFER_LOW < GW_BUFFER_HIGH < GW_BUFFER_HARD, got ${backpressure.lowBytes} / ${backpressure.highBytes} / ${backpressure.hardBytes}`);
  }
  const resume = {
    enabled: envEnum(env, 'GW_RESUME', ['on', 'off'] as const, 'on') === 'on',
    ttlMs: envInt(env, 'GW_RESUME_TTL_MS', 30_000, 1_000),
    frames: envInt(env, 'GW_RESUME_FRAMES', 64, 1),
    ringBytes: envInt(env, 'GW_RESUME_RING_BYTES', 262_144, 1_024),
    maxBytes: envInt(env, 'GW_RESUME_MAX_BYTES', 67_108_864, 1_024),
  };
  const cookieSecure = envEnum(env, 'GW_COOKIE_SECURE', ['0', '1'] as const, production ? '1' : '0') === '1';
  const sseSession = { ttlS: envInt(env, 'GW_SSE_SESSION_TTL_S', 900, 10), cookieSecure };
  const shutdownTimeoutMs = envInt(env, 'GW_SHUTDOWN_TIMEOUT_MS', 25_000, 1_000);
  const drain = { graceMs: envInt(env, 'GW_DRAIN_GRACE_MS', 5_000, 0), windowMs: envInt(env, 'GW_DRAIN_MS', 10_000, 0) };
  if (drain.graceMs + drain.windowMs + 1_000 > shutdownTimeoutMs) {
    throw new Error(`GW_DRAIN_GRACE_MS + GW_DRAIN_MS + 1000 must be <= GW_SHUTDOWN_TIMEOUT_MS (${drain.graceMs} + ${drain.windowMs} + 1000 > ${shutdownTimeoutMs})`);
  }
  const trustedProxies = (env.GW_TRUSTED_PROXIES ?? '').split(',').map((c) => c.trim()).filter(Boolean).map(parseCidr);
  const tickMs = envInt(env, 'GW_TICK_MS', 25, 1);
  if (tickMs > 1000) throw new Error(`GW_TICK_MS must be <= 1000, got ${tickMs}`);
  const maxCellsPerFrame = envInt(env, 'GW_MAX_CELLS_PER_FRAME', 500, 10);
  if (maxCellsPerFrame > 10_000) throw new Error(`GW_MAX_CELLS_PER_FRAME must be <= 10000, got ${maxCellsPerFrame}`);
  const usageWindowS = envInt(env, 'GW_USAGE_WINDOW_S', 120, 10);
  if (usageWindowS > 3600) throw new Error(`GW_USAGE_WINDOW_S must be <= 3600, got ${usageWindowS}`);
  const syntheticTopic = env.GW_SYNTHETIC_TOPIC || null;
  if (syntheticTopic && production) throw new Error('GW_SYNTHETIC_TOPIC is a dev-only knob (tools/agg-flood), refused with NODE_ENV=production');

  return {
    port,
    instanceId,
    shutdownTimeoutMs,
    logLevel: envEnum(env, 'LOG_LEVEL', LOG_LEVELS, 'info'),
    production,
    tickets: { keys, skewS: envInt(env, 'TICKET_SKEW_S', 5, 0), singleUse, replayPolicy: envEnum(env, 'TICKET_REPLAY_POLICY', ['closed', 'open'] as const, 'closed') },
    redis: redisConfigFromEnv(env, 'REDIS'),
    corsOrigins,
    windows,
    windowSpecs,
    source: {
      topic: env.AGGREGATES_TOPIC || 'aggregates.out',
      horizonMs: envInt(env, 'GW_WARMUP_HORIZON_MS', defaultHorizon, 0),
      batch: envInt(env, 'GW_SOURCE_BATCH', 500, 1),
      maxTypesPerTenant: envInt(env, 'GW_MAX_TYPES_PER_TENANT', 200, 1),
    },
    alerts: {
      enabled: envEnum(env, 'GW_ALERTS', ['on', 'off'] as const, 'on') === 'on',
      topic: env.GW_ALERTS_TOPIC || TOPIC_ALERTS_CHANGED,
      recentMs: envInt(env, 'GW_ALERT_RECENT_MS', 3_600_000, 0),
    },
    usage: {
      enabled: envEnum(env, 'GW_USAGE', ['on', 'off'] as const, 'on') === 'on',
      windowS: usageWindowS,
    },
    drain,
    trustedProxies,
    maxCellsPerFrame,
    permessageDeflate: envEnum(env, 'GW_PERMESSAGE_DEFLATE', ['off', 'on'] as const, 'off') === 'on',
    syntheticTopic,
    rateHz,
    tickMs,
    resume,
    resyncMinIntervalMs: envInt(env, 'GW_RESYNC_MIN_INTERVAL_MS', 2_000, 0),
    pipeline: {
      staleMs: envInt(env, 'GW_PIPELINE_STALE_MS', 15_000, 1_000),
      lagMax: envInt(env, 'GW_PIPELINE_LAG_MAX', 1_000, 1),
      statusIntervalMs: envInt(env, 'GW_STATUS_INTERVAL_MS', 5_000, 500),
      subIdleMs: envInt(env, 'GW_SUB_IDLE_MS', 30_000, 1_000),
    },
    freshness: {
      url: httpUrl(env, 'GW_QUERY_API_URL', 'http://localhost:8050'),
      key: env.GW_QUERY_API_KEY || undefined,
      pollMs: envInt(env, 'GW_FRESHNESS_POLL_MS', 10_000, 1_000),
      timeoutMs: 2_000,
    },
    sseSession,
    backpressure,
    heartbeatMs: envInt(env, 'GW_HEARTBEAT_MS', DEFAULT_HEARTBEAT_MS, 100),
    maxSessionAgeMs: envInt(env, 'GW_MAX_SESSION_AGE_MS', 3_600_000, 1_000),
    limits: {
      maxConnections: envInt(env, 'GW_MAX_CONNECTIONS', 5_000, 1),
      maxConnPerTenant: envInt(env, 'GW_MAX_CONN_PER_TENANT', 50, 1),
      connectPerTenant: rate(env, 'GW_CONNECT_RATE_PER_TENANT', 'GW_CONNECT_BURST_PER_TENANT', 5, 20),
      connectPerIp: rate(env, 'GW_CONNECT_RATE_PER_IP', 'GW_CONNECT_BURST_PER_IP', 10, 30),
      maxSubsPerConn: envInt(env, 'GW_MAX_SUBS_PER_CONN', 20, 1),
      maxClientFrameBytes,
      clientMsg: rate(env, 'GW_CLIENT_MSG_RATE', 'GW_CLIENT_MSG_BURST', 20, 40),
    },
    tenantLabelMax: envInt(env, 'TENANT_LABEL_MAX', 100, 0),
    revocation: {
      enabled: envEnum(env, 'GW_REVOCATION', ['on', 'off'] as const, 'on') === 'on',
      topic: env.CONFIG_TOPIC || 'config.changed',
      kafka: loadKafkaClientConfig(env, `realtime-gateway-${instanceId}`),
      registry: { url: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081', timeoutMs: envInt(env, 'SCHEMA_REGISTRY_TIMEOUT_MS', 2_000, 1) },
    },
  };
}

/** "10.0.0.0/8", "172.16.0.0/12", "127.0.0.1" (= /32), "::1" (= /128) -> "addr/prefix"; anything else throws. */
export function parseCidr(c: string): string {
  const [addr, len, extra] = c.split('/');
  const family = isIP(addr);
  if (!family || extra !== undefined) throw new Error(`GW_TRUSTED_PROXIES: "${c}" is not an IP or CIDR`);
  const max = family === 4 ? 32 : 128;
  const prefix = len === undefined ? max : Number(len);
  if (!Number.isInteger(prefix) || prefix < 0 || prefix > max || (len !== undefined && !/^\d+$/.test(len))) throw new Error(`GW_TRUSTED_PROXIES: bad prefix in "${c}"`);
  return `${addr}/${prefix}`;
}

function httpUrl(env: Record<string, string | undefined>, name: string, def: string): string {
  const v = env[name] || def;
  let u: URL;
  try {
    u = new URL(v);
  } catch {
    throw new Error(`${name} must be an http(s) URL`);
  }
  if (u.protocol !== 'http:' && u.protocol !== 'https:') throw new Error(`${name} must be an http(s) URL`);
  return v;
}
