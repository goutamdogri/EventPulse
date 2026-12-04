// Open-loop HTTP load for the isolation tests (S5-F10): requests are sent on a fixed schedule (rate per second),
// never waiting for responses, so a slow server cannot slow the offered load down (no coordinated omission: each
// latency is measured from the scheduled send time). node:http with a keep-alive agent per generator.
// Imports node builtins only: it also runs as a child process (flood.ts) with `node src/flood.ts`.
import http from 'node:http';
import { randomUUID } from 'node:crypto';

export interface LoadOptions {
  url: string; // http://localhost:PORT
  apiKey: string;
  ratePerS: number;
  seconds: number;
  /** Payload padding in bytes (default 64). */
  padBytes?: number;
  maxSockets?: number;
}

export interface LoadResult {
  sent: number;
  statuses: Record<string, number>;
  /** Per request, ms from its scheduled time to the end of its response (only 2xx/4xx/5xx; errors counted apart). */
  latenciesMs: number[];
  /** Latencies of 202s only: the number the isolation bound is stated on. */
  acceptedMs: number[];
  seconds: number;
  maxScheduleLagMs: number;
}

export async function openLoop(o: LoadOptions): Promise<LoadResult> {
  const u = new URL(o.url);
  const agent = new http.Agent({ keepAlive: true, maxSockets: o.maxSockets ?? 256 });
  const pad = 'x'.repeat(o.padBytes ?? 64);
  const r: LoadResult = { sent: 0, statuses: {}, latenciesMs: [], acceptedMs: [], seconds: 0, maxScheduleLagMs: 0 };
  const inflight = new Set<Promise<void>>();
  const total = Math.round(o.ratePerS * o.seconds);
  const t0 = performance.now();
  const one = (scheduled: number) => {
    const body = JSON.stringify({ event_id: randomUUID(), type: 'isolation.load', occurred_at: new Date().toISOString(), schema_version: 1, payload: { pad } });
    const p = new Promise<void>((resolve) => {
      const q = http.request(
        { host: u.hostname, port: u.port, path: '/v1/events', method: 'POST', agent, headers: { authorization: `Bearer ${o.apiKey}`, 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) } },
        (res) => {
          res.resume();
          res.on('end', () => {
            const ms = performance.now() - scheduled;
            const s = String(res.statusCode);
            r.statuses[s] = (r.statuses[s] ?? 0) + 1;
            r.latenciesMs.push(ms);
            if (res.statusCode === 202) r.acceptedMs.push(ms);
            resolve();
          });
        },
      );
      q.on('error', () => {
        r.statuses.network_error = (r.statuses.network_error ?? 0) + 1;
        resolve();
      });
      q.end(body);
    });
    inflight.add(p);
    void p.then(() => inflight.delete(p));
  };
  while (r.sent < total) {
    const now = performance.now();
    while (r.sent < total) {
      const scheduled = t0 + (r.sent / o.ratePerS) * 1000;
      if (scheduled > now) break;
      r.maxScheduleLagMs = Math.max(r.maxScheduleLagMs, now - scheduled);
      r.sent++;
      one(scheduled);
    }
    const next = t0 + (r.sent / o.ratePerS) * 1000;
    await new Promise((res) => setTimeout(res, Math.max(0, Math.min(5, next - performance.now()))));
  }
  await Promise.all(inflight);
  r.seconds = (performance.now() - t0) / 1000;
  agent.destroy();
  return r;
}

export const pct = (xs: number[], p: number): number => {
  if (xs.length === 0) return Number.NaN;
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)];
};

export function summarize(r: LoadResult) {
  return {
    sent: r.sent,
    seconds: Number(r.seconds.toFixed(2)),
    statuses: r.statuses,
    accepted_per_s: Number(((r.statuses['202'] ?? 0) / r.seconds).toFixed(2)),
    p50_ms: Number(pct(r.acceptedMs, 50).toFixed(2)),
    p95_ms: Number(pct(r.acceptedMs, 95).toFixed(2)),
    p99_ms: Number(pct(r.acceptedMs, 99).toFixed(2)),
    max_ms: Number(Math.max(0, ...r.acceptedMs).toFixed(2)),
    max_schedule_lag_ms: Number(r.maxScheduleLagMs.toFixed(2)),
  };
}
