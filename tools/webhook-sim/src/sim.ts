// tools/webhook-sim (S5-F8, step 9b): a webhook receiver whose behaviour is switched at runtime, for the notifier's
// tests and experiments (R10). Plain node:http, node builtins only.
//
// Modes (per path via POST /_control {path, mode}, for one request via header X-Sim-Mode, else the default):
//   ok               200
//   status:<code>    that status, always
//   slow:<ms>        wait, then 200
//   hang             never answer (the client must time out)
//   flaky:<p>        500 with probability p (0..1), else 200
//   fail-n:<n>       500 for the first n deliveries of each Idempotency-Key (of the path without one), then 200
//   redirect:<url>   302 Location: <url>
//   big:<bytes>      200 with a body of that many bytes (response caps)
//   reset            destroy the socket without answering
//   retry-after:<s>  429 + Retry-After: s for the first delivery of each key, then 200
//
// Records every delivery (GET /_received) and dedups by Idempotency-Key: `effective` = keys that got a 2xx,
// `duplicates` = deliveries of a key after its first 2xx (what a receiver deduping by the key would drop).
// Signatures (S5-F9, step 10): given the endpoint secrets (SimOptions.secrets, setSecrets(), or POST /_control
// {secrets, path}), every delivery's X-EventPulse-Signature is checked with the receiver-side verify() of
// packages/webhook-signing over the raw body bytes: `signature` valid | invalid | missing, `signatureValid`, and the
// stats count them. Without secrets for a path: unchecked.
import { createServer } from 'node:http';
import { verify } from '@eventpulse/webhook-signing';
import type { IncomingMessage, Server, ServerResponse } from 'node:http';

export type Mode =
  | { kind: 'ok' }
  | { kind: 'status'; code: number }
  | { kind: 'slow'; ms: number }
  | { kind: 'hang' }
  | { kind: 'flaky'; p: number }
  | { kind: 'fail-n'; n: number }
  | { kind: 'redirect'; url: string }
  | { kind: 'big'; bytes: number }
  | { kind: 'reset' }
  | { kind: 'retry-after'; s: number };

export const MODE_NAMES = ['ok', 'status', 'slow', 'hang', 'flaky', 'fail-n', 'redirect', 'big', 'reset', 'retry-after'] as const;

export class ModeError extends Error {}

/** "status:503", "slow:200", "hang", ... */
export function parseMode(s: string): Mode {
  const i = s.indexOf(':');
  const kind = (i < 0 ? s : s.slice(0, i)).trim();
  const arg = i < 0 ? '' : s.slice(i + 1).trim();
  const num = (min: number, max: number) => {
    const n = Number(arg);
    if (arg === '' || !Number.isFinite(n) || n < min || n > max) throw new ModeError(`mode ${kind} needs a number in [${min}, ${max}], got "${arg}"`);
    return n;
  };
  switch (kind) {
    case 'ok':
    case 'hang':
    case 'reset':
      return { kind };
    case 'status':
      return { kind, code: Math.trunc(num(100, 599)) };
    case 'slow':
      return { kind, ms: num(0, 600_000) };
    case 'flaky':
      return { kind, p: num(0, 1) };
    case 'fail-n':
      return { kind, n: Math.trunc(num(0, 1_000_000)) };
    case 'big':
      return { kind, bytes: Math.trunc(num(0, 1_073_741_824)) };
    case 'retry-after':
      return { kind, s: Math.trunc(num(0, 86_400)) };
    case 'redirect':
      if (!/^https?:\/\//.test(arg)) throw new ModeError(`mode redirect needs an http(s) URL, got "${arg}"`);
      return { kind, url: arg };
    default:
      throw new ModeError(`unknown mode "${s}" (${MODE_NAMES.join(', ')})`);
  }
}

export const describeMode = (m: Mode): string => {
  switch (m.kind) {
    case 'status': return `status:${m.code}`;
    case 'slow': return `slow:${m.ms}`;
    case 'flaky': return `flaky:${m.p}`;
    case 'fail-n': return `fail-n:${m.n}`;
    case 'redirect': return `redirect:${m.url}`;
    case 'big': return `big:${m.bytes}`;
    case 'retry-after': return `retry-after:${m.s}`;
    default: return m.kind;
  }
};

export interface Delivery {
  at: string;
  path: string;
  method: string;
  idempotencyKey: string | null;
  deliveryId: string | null;
  attempt: number | null;
  mode: string;
  /** What the sim answered: a status code, or "hang" / "reset". */
  answered: number | 'hang' | 'reset';
  headers: Record<string, string | string[] | undefined>;
  body: unknown;
  bodyBytes: number;
  /** S5-F9: valid | invalid | missing (no header), or unchecked (the sim has no secret for this path). */
  signature: 'unchecked' | 'valid' | 'invalid' | 'missing';
  /** true / false when checked, null when unchecked. */
  signatureValid: boolean | null;
  /** Why it did not verify (verify()'s reason: mismatch, timestamp_out_of_tolerance, malformed, ...). */
  signatureError?: string;
  /** Which of the given secrets verified (0 = the first). */
  signatureSecretIndex?: number;
}

export interface SimStats {
  deliveries: number;
  /** Distinct Idempotency-Keys that got a 2xx: what reached the receiver's business logic once each. */
  effective: number;
  /** Deliveries of a key AFTER its first 2xx: dropped by a receiver that dedups by Idempotency-Key. */
  duplicates: number;
  /** Deliveries without an Idempotency-Key. */
  withoutKey: number;
  byStatus: Record<string, number>;
  /** Most requests in flight at once (per path when asked for one path): bulkhead checks (S5-F8, 9c). */
  maxConcurrent: number;
  /** In flight right now. */
  inflight: number;
  /** S5-F9: deliveries whose signature verified / did not (missing included); unchecked ones are in neither. */
  signatureValid: number;
  signatureInvalid: number;
}

export interface SimOptions {
  port?: number;
  host?: string;
  /** Host used by url() (default 127.0.0.1: a webhook URL may not name localhost, S5-F9). */
  urlHost?: string;
  defaultMode?: Mode;
  /** S5-F9: secrets to verify signatures with, for every path (setSecrets() per path). */
  secrets?: string[];
  /** verify() tolerance (300 s). */
  toleranceS?: number;
  /** Max body read per request (default 1 MiB); bigger bodies are truncated in the record. */
  maxBodyBytes?: number;
  /** Deliveries kept (default 100 000). */
  maxRecords?: number;
  random?: () => number;
  /** Stage 7 step 1b: answers /healthz and /readyz first (packages/lifecycle's handle); returns true when it did. */
  health?: (req: IncomingMessage, res: ServerResponse) => boolean;
}

export interface Sim {
  server: Server;
  port: number;
  url: (path?: string) => string;
  setMode(mode: Mode | string, path?: string): void;
  /** S5-F9: the secrets a path's deliveries are verified with (no path: the default for every path). */
  setSecrets(secrets: string[], path?: string): void;
  reset(): void;
  stats(path?: string): SimStats;
  received(path?: string): Delivery[];
  close(): Promise<void>;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function startSim(o: SimOptions = {}): Promise<Sim> {
  const maxBody = o.maxBodyBytes ?? 1_048_576;
  const maxRecords = o.maxRecords ?? 100_000;
  const random = o.random ?? Math.random;
  let defaultMode: Mode = o.defaultMode ?? { kind: 'ok' };
  const pathModes = new Map<string, Mode>();
  const records: Delivery[] = [];
  /** per (path, key) deliveries so far, for fail-n and retry-after */
  const seen = new Map<string, number>();
  /** keys that got a 2xx */
  const delivered = new Set<string>();
  const hanging = new Set<ServerResponse>();
  /** path -> in flight now / max in flight */
  const conc = new Map<string, { now: number; max: number }>();

  let defaultSecrets: string[] = o.secrets ?? [];
  const pathSecrets = new Map<string, string[]>();
  const toMode = (m: Mode | string) => (typeof m === 'string' ? parseMode(m) : m);

  const readBody = async (req: IncomingMessage): Promise<{ text: string; raw: Buffer; bytes: number }> => {
    const chunks: Buffer[] = [];
    let bytes = 0;
    for await (const c of req) {
      bytes += (c as Buffer).length;
      if (bytes <= maxBody) chunks.push(c as Buffer);
    }
    const raw = Buffer.concat(chunks);
    return { text: raw.toString('utf8'), raw, bytes };
  };

  const json = (res: ServerResponse, status: number, body: unknown) => {
    const s = JSON.stringify(body);
    res.writeHead(status, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(s) });
    res.end(s);
  };

  const statsOf = (rs: Delivery[]): SimStats => {
    const okKeys = new Set<string>();
    let duplicates = 0;
    let withoutKey = 0;
    const byStatus: Record<string, number> = {};
    for (const d of rs) {
      byStatus[String(d.answered)] = (byStatus[String(d.answered)] ?? 0) + 1;
      if (!d.idempotencyKey) {
        withoutKey++;
        continue;
      }
      const ok = typeof d.answered === 'number' && d.answered >= 200 && d.answered < 300;
      if (okKeys.has(d.idempotencyKey)) duplicates++;
      else if (ok) okKeys.add(d.idempotencyKey);
    }
    return { deliveries: rs.length, effective: okKeys.size, duplicates, withoutKey, byStatus, maxConcurrent: 0, inflight: 0, signatureValid: rs.filter((d) => d.signatureValid === true).length, signatureInvalid: rs.filter((d) => d.signatureValid === false).length };
  };
  const withConc = (s: SimStats, path?: string): SimStats => {
    if (path) return { ...s, maxConcurrent: conc.get(path)?.max ?? 0, inflight: conc.get(path)?.now ?? 0 };
    let max = 0;
    let now = 0;
    for (const c of conc.values()) {
      max = Math.max(max, c.max);
      now += c.now;
    }
    return { ...s, maxConcurrent: max, inflight: now };
  };

  async function control(req: IncomingMessage, res: ServerResponse, path: string) {
    if (path === '/_health') return json(res, 200, { ok: true });
    if (path === '/_received') {
      const q = new URL(req.url ?? '/', 'http://x').searchParams.get('path') ?? undefined;
      if (req.method === 'DELETE') {
        records.length = 0;
        seen.clear();
        delivered.clear();
        conc.clear();
        return json(res, 200, { cleared: true });
      }
      const rs = q ? records.filter((r) => r.path === q) : records;
      return json(res, 200, { stats: withConc(statsOf(rs), q), deliveries: rs });
    }
    if (path === '/_control' && req.method === 'POST') {
      try {
        const b = JSON.parse((await readBody(req)).text || '{}');
        if (b.reset) {
          api.reset();
          return json(res, 200, { reset: true });
        }
        if (Array.isArray(b.secrets)) api.setSecrets(b.secrets.map(String), b.path);
        if (b.mode !== undefined) api.setMode(b.mode, b.path);
        return json(res, 200, { default: describeMode(defaultMode), paths: Object.fromEntries([...pathModes].map(([p, m]) => [p, describeMode(m)])) });
      } catch (e) {
        return json(res, 400, { message: (e as Error).message });
      }
    }
    if (path === '/_control') return json(res, 200, { default: describeMode(defaultMode), paths: Object.fromEntries([...pathModes].map(([p, m]) => [p, describeMode(m)])) });
    return json(res, 404, { message: 'unknown control path' });
  }

  async function deliver(req: IncomingMessage, res: ServerResponse, path: string) {
    const c = conc.get(path) ?? { now: 0, max: 0 };
    conc.set(path, c);
    c.now++;
    c.max = Math.max(c.max, c.now);
    let counted = true;
    const out = () => {
      if (!counted) return;
      counted = false;
      c.now--;
    };
    res.once('finish', out);
    res.once('close', out);
    const header = req.headers['x-sim-mode'];
    let mode: Mode;
    try {
      mode = typeof header === 'string' ? parseMode(header) : (pathModes.get(path) ?? defaultMode);
    } catch (e) {
      return json(res, 400, { message: (e as Error).message });
    }
    const { text, raw, bytes } = await readBody(req);
    let body: unknown = text;
    try {
      body = text ? JSON.parse(text) : null;
    } catch {
      /* not JSON: keep the text */
    }
    const key = typeof req.headers['idempotency-key'] === 'string' ? (req.headers['idempotency-key'] as string) : null;
    const counterKey = `${path}\u0000${key ?? ''}`;
    const nth = (seen.get(counterKey) ?? 0) + 1;
    seen.set(counterKey, nth);
    const rec: Delivery = {
      at: new Date().toISOString(),
      path,
      method: req.method ?? 'POST',
      idempotencyKey: key,
      deliveryId: (req.headers['x-eventpulse-delivery'] as string) ?? null,
      attempt: req.headers['x-eventpulse-attempt'] ? Number(req.headers['x-eventpulse-attempt']) : null,
      mode: describeMode(mode),
      answered: 200,
      headers: req.headers,
      body,
      bodyBytes: bytes,
      signature: 'unchecked',
      signatureValid: null,
    };
    const secrets = pathSecrets.get(path) ?? defaultSecrets;
    if (secrets.length > 0) {
      const h = req.headers['x-eventpulse-signature'];
      const v = verify(raw, typeof h === 'string' ? h : undefined, secrets, o.toleranceS ?? 300);
      rec.signature = v.ok ? 'valid' : v.reason === 'missing' ? 'missing' : 'invalid';
      rec.signatureValid = v.ok;
      if (v.ok) rec.signatureSecretIndex = v.secretIndex;
      else rec.signatureError = v.reason;
    }
    const record = (answered: Delivery['answered']) => {
      rec.answered = answered;
      if (records.length >= maxRecords) records.shift();
      records.push(rec);
      if (key && typeof answered === 'number' && answered >= 200 && answered < 300) delivered.add(key);
    };
    const reply = (status: number, headers: Record<string, string> = {}, payload = '{"ok":true}') => {
      record(status);
      res.writeHead(status, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(payload), ...headers });
      res.end(payload);
    };
    switch (mode.kind) {
      case 'ok':
        return reply(200);
      case 'status':
        return reply(mode.code, {}, JSON.stringify({ status: mode.code }));
      case 'slow':
        await sleep(mode.ms);
        return reply(200);
      case 'hang':
        record('hang');
        hanging.add(res);
        res.on('close', () => hanging.delete(res));
        return; // never answered
      case 'flaky':
        return random() < mode.p ? reply(500, {}, '{"error":"flaky"}') : reply(200);
      case 'fail-n':
        return nth <= mode.n ? reply(500, {}, JSON.stringify({ error: 'fail-n', nth })) : reply(200);
      case 'redirect':
        return reply(302, { location: mode.url }, '');
      case 'big': {
        record(200);
        res.writeHead(200, { 'content-type': 'application/octet-stream', 'content-length': String(mode.bytes) });
        const chunk = Buffer.alloc(Math.min(65_536, Math.max(1, mode.bytes)), 0x61);
        let left = mode.bytes;
        while (left > 0 && !res.destroyed) {
          const n = Math.min(left, chunk.length);
          if (!res.write(n === chunk.length ? chunk : chunk.subarray(0, n))) await new Promise((r) => res.once('drain', r).once('close', r));
          left -= n;
        }
        if (!res.destroyed) res.end();
        return;
      }
      case 'reset':
        record('reset');
        req.socket.destroy();
        return;
      case 'retry-after':
        return nth === 1 ? reply(429, { 'retry-after': String(mode.s) }, '{"error":"slow down"}') : reply(200);
    }
  }

  const server = createServer((req, res) => {
    if (o.health?.(req, res)) return;
    const path = (req.url ?? '/').split('?')[0];
    const h = path.startsWith('/_') ? control(req, res, path) : deliver(req, res, path);
    h.catch((e) => {
      if (!res.headersSent) json(res, 500, { message: (e as Error).message });
    });
  });
  // a hanging response must not keep the server from closing
  server.keepAliveTimeout = 1_000;
  await new Promise<void>((resolve) => server.listen(o.port ?? 0, o.host ?? '0.0.0.0', resolve));
  const port = (server.address() as { port: number }).port;

  const api: Sim = {
    server,
    port,
    url: (p = '/hook') => `http://${o.urlHost ?? '127.0.0.1'}:${port}${p}`,
    setSecrets(secrets, path) {
      if (path) pathSecrets.set(path, [...secrets]);
      else defaultSecrets = [...secrets];
    },
    setMode(m, path) {
      const mode = toMode(m);
      if (path) pathModes.set(path, mode);
      else defaultMode = mode;
    },
    reset() {
      records.length = 0;
      seen.clear();
      delivered.clear();
      conc.clear();
      pathModes.clear();
      pathSecrets.clear();
      defaultSecrets = o.secrets ?? [];
      defaultMode = o.defaultMode ?? { kind: 'ok' };
    },
    stats: (path) => withConc(statsOf(path ? records.filter((r) => r.path === path) : records), path),
    received: (path) => (path ? records.filter((r) => r.path === path) : [...records]),
    async close() {
      for (const r of hanging) r.destroy();
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
  return api;
}
