// One structured logger for every service (Stage 7 step 2a, S7-F8).
//
//   createLogger({ service })   pino, JSON on stdout, one line per event:
//     { "ts": "2026-12-06T10:00:00.000Z", "level": "info", "service": "ingest-api", "version": "sha-...", "pod": "...",
//       "msg": "...", "request_id": "...", "tenant_id": "...", "trace_id": "...", "span_id": "..." }
//     service / version / pod: base fields (SERVICE_VERSION, HOSTNAME); the context fields come from the
//     AsyncLocalStorage of withLogContext() (a request, a batch), and from the trace context once step 2b sets it.
//
// Environment
//   LOG_LEVEL      trace | debug | info | warn | error | fatal | silent. Unset: LOG_ENABLED=true means debug (the
//                  Stage 0-6 "verbose" switch: what it turned on is per-batch chatter), anything else means info.
//   LOG_PRETTY     1: human-readable lines (pino-pretty) for a local terminal; never in containers
//   LOG_SLOW_MS    requests slower than this are logged (warn), sampled by LOG_SAMPLE_RATE (default 1000 / 0.01)
//   LOG_SAMPLE_RATE
//
// Hot-path policy: nothing per request or per message at info. Errors always; slow requests sampled; per-batch
// summaries at debug.
// Redaction: authorization / x-api-key headers, any *.password / *.secret / *.token / *.api_key field, webhook bodies.
import { AsyncLocalStorage } from 'node:async_hooks';
import { hostname } from 'node:os';
import { format } from 'node:util';
import pino from 'pino';
import { trace } from '@opentelemetry/api';
import type { Logger, LoggerOptions } from 'pino';

export type { Logger } from 'pino';
export const LEVELS = ['trace', 'debug', 'info', 'warn', 'error', 'fatal', 'silent'] as const;
export type Level = (typeof LEVELS)[number];

/** Fields every line of the current request / batch carries. */
export interface LogContext {
  request_id?: string;
  tenant_id?: string;
  trace_id?: string;
  span_id?: string;
  [k: string]: string | number | undefined;
}

const store = new AsyncLocalStorage<LogContext>();

/** Run fn with these context fields on every line it logs (nested calls merge, inner wins). */
export function withLogContext<T>(fields: LogContext, fn: () => T): T {
  return store.run({ ...(store.getStore() ?? {}), ...fields }, fn);
}

/** Add fields to the current context (no-op outside one). */
export function addLogContext(fields: LogContext): void {
  const cur = store.getStore();
  if (cur) Object.assign(cur, fields);
}

export const currentLogContext = (): LogContext | undefined => store.getStore();

/** Context providers run on every line (step 2b registers the active span's trace_id / span_id). */
const providers: Array<() => LogContext | undefined> = [
  // the active span, when sampled (packages/telemetry): Grafana jumps from a log line to its trace
  () => {
    const sc = trace.getActiveSpan()?.spanContext();
    return sc && (sc.traceFlags & 1) === 1 ? { trace_id: sc.traceId, span_id: sc.spanId } : undefined;
  },
];
export function addContextProvider(fn: () => LogContext | undefined): void {
  providers.push(fn);
}

export function levelFromEnv(env: Record<string, string | undefined> = process.env): Level {
  const raw = (env.LOG_LEVEL ?? '').trim().toLowerCase();
  if (raw) {
    if (!(LEVELS as readonly string[]).includes(raw)) throw new Error(`LOG_LEVEL must be one of ${LEVELS.join(', ')}, got "${env.LOG_LEVEL}"`);
    return raw as Level;
  }
  return env.LOG_ENABLED === 'true' ? 'debug' : 'info';
}

export const REDACT_PATHS = [
  'req.headers.authorization',
  'req.headers["x-api-key"]',
  'headers.authorization',
  'headers["x-api-key"]',
  'authorization',
  '*.password',
  '*.secret',
  '*.token',
  '*.api_key',
  'password',
  'secret',
  'webhook.body',
  'body.webhook',
];

export interface CreateLoggerOptions {
  service: string;
  version?: string;
  level?: Level;
  /** Tests: write here instead of stdout. */
  destination?: pino.DestinationStream;
  env?: Record<string, string | undefined>;
}

let processLogger: Logger | undefined;

/**
 * The process's logger, for shared packages (packages/pg, packages/lifecycle...): the first one a service created with
 * createLogger(), else one named after SERVICE_NAME.
 */
export function getLogger(): Logger {
  processLogger ??= createLogger({ service: process.env.SERVICE_NAME || 'eventpulse' });
  return processLogger;
}

export function createLogger(o: CreateLoggerOptions): Logger {
  const env = o.env ?? process.env;
  const opts: LoggerOptions = {
    level: o.level ?? levelFromEnv(env),
    messageKey: 'msg',
    base: { service: o.service, version: o.version ?? env.SERVICE_VERSION ?? 'dev', pod: env.HOSTNAME ?? hostname() },
    timestamp: () => `,"ts":"${new Date().toISOString()}"`,
    formatters: { level: (label) => ({ level: label }) },
    redact: { paths: REDACT_PATHS, censor: '[redacted]' },
    mixin() {
      const out: LogContext = {};
      for (const p of providers) Object.assign(out, p() ?? {});
      Object.assign(out, store.getStore() ?? {});
      return out;
    },
  };
  if (o.destination) return pino(opts, o.destination);
  const logger =
    env.LOG_PRETTY === '1'
      ? pino({ ...opts, transport: { target: 'pino-pretty', options: { translateTime: 'SYS:HH:MM:ss.l', ignore: 'pid,hostname,pod,version' } } })
      : pino(opts, pino.destination({ dest: 1, sync: true }));
  processLogger ??= logger;
  return logger;
}

/** A `(line) => void` for the modules that take a log callback (Stage 0-6 style), at the given level. */
export const lineLogger = (logger: Logger, level: 'debug' | 'info' | 'warn' | 'error' = 'info') => (line: string) => logger[level](line);

/** Slow-request sampling (LOG_SLOW_MS / LOG_SAMPLE_RATE): true when this request should be logged. */
export function slowRequestPolicy(env: Record<string, string | undefined> = process.env, random: () => number = Math.random) {
  const slowMs = Number(env.LOG_SLOW_MS ?? 1000);
  const rate = Number(env.LOG_SAMPLE_RATE ?? 0.01);
  return (durationMs: number) => durationMs >= slowMs && random() < rate;
}

type Lvl = 'debug' | 'info' | 'warn' | 'error';
export interface TextLogger {
  debug(...args: unknown[]): void;
  info(...args: unknown[]): void;
  warn(...args: unknown[]): void;
  error(...args: unknown[]): void;
  /** the pino logger underneath (structured fields, child loggers) */
  readonly pino: Logger;
}

/**
 * Console-style calls on a pino logger: logger.error('[pg idle client error]', e.message) and logger.error(err) both
 * become one JSON line (pino alone keeps only the first string and drops the rest). The pino call shape
 * logger.info({ field: 1 }, 'msg') passes through unchanged. Every service's src/log.ts exports one of these as
 * `logger`, so console.* could be replaced one for one.
 */
export function textLogger(logger: Logger): TextLogger {
  const at = (level: Lvl) => (...args: unknown[]) => {
    if (!logger.isLevelEnabled(level)) return;
    const [first, ...rest] = args;
    if (first instanceof Error && rest.length === 0) return logger[level]({ err: first }, first.message);
    if (first !== null && typeof first === 'object' && !(first instanceof Error) && (rest.length === 0 || typeof rest[0] === 'string')) {
      return logger[level](first as object, rest.length ? format(...rest) : undefined);
    }
    const err = args.find((a): a is Error => a instanceof Error);
    const msg = format(...args.map((a) => (a instanceof Error ? a.message : a)));
    if (err) logger[level]({ err }, msg);
    else logger[level](msg);
  };
  return { debug: at('debug'), info: at('info'), warn: at('warn'), error: at('error'), pino: logger };
}

/**
 * The slow-request log: a request at or above LOG_SLOW_MS is logged (warn) with a probability of LOG_SAMPLE_RATE,
 * never every request (hot-path policy). Wired as packages/metrics HttpMetrics.instrument's onFinish.
 */
export function slowRequests(logger: Logger, env: Record<string, string | undefined> = process.env, random: () => number = Math.random) {
  const shouldLog = slowRequestPolicy(env, random);
  return (r: { route: string; method: string; code: number; ms: number }) => {
    if (shouldLog(r.ms)) logger.warn({ route: r.route, method: r.method, code: r.code, duration_ms: Math.round(r.ms) }, `slow request ${r.method} ${r.route} ${r.code} in ${Math.round(r.ms)} ms`);
  };
}
