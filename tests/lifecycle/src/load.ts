// A constant-rate HTTP load against one ingest-api (Stage 7 step 1b, SIGTERM under load). node:http with a keep-alive
// agent, so a connection the server closes badly shows up as a reset (ECONNRESET / "socket hang up") and not as a
// fetch-level generic failure. Every request's event_id and outcome is kept.
import { Agent, request } from 'node:http';
import { randomUUID } from 'node:crypto';

export interface Outcome {
  eventId: string;
  at: number;
  status?: number;
  reason?: string;
  /** ECONNREFUSED (the server stopped accepting: a load balancer sends the client elsewhere), ECONNRESET, ... */
  error?: string;
  /** request to response, ms (step 2b's overhead measurement) */
  ms?: number;
}

export interface LoadOptions {
  port: number;
  apiKey: string;
  rate: number;
  durationMs: number;
  tenantType?: string;
}

export async function constantLoad(o: LoadOptions): Promise<Outcome[]> {
  const agent = new Agent({ keepAlive: true, maxSockets: 32 });
  const outcomes: Outcome[] = [];
  const pending: Promise<void>[] = [];
  const t0 = Date.now();
  const interval = 1000 / o.rate;
  let refused = false;
  for (let i = 0; Date.now() - t0 < o.durationMs; i++) {
    const due = t0 + i * interval;
    const wait = due - Date.now();
    if (wait > 0) await new Promise((r) => setTimeout(r, wait));
    // Once the server refused a connection it is gone for this client (a load balancer would route elsewhere).
    if (refused) break;
    const eventId = randomUUID();
    const body = JSON.stringify({ event_id: eventId, type: o.tenantType ?? 'lifecycle.sigterm', occurred_at: new Date().toISOString(), schema_version: 1, payload: { i } });
    const out: Outcome = { eventId, at: Date.now() - t0 };
    const sent = performance.now();
    outcomes.push(out);
    pending.push(
      new Promise<void>((resolve) => {
        const req = request(
          { host: '127.0.0.1', port: o.port, path: '/v1/events', method: 'POST', agent, headers: { authorization: `Bearer ${o.apiKey}`, 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) }, timeout: 20_000 },
          (res) => {
            let b = '';
            res.on('data', (c) => (b += c));
            res.on('end', () => {
              out.ms = performance.now() - sent;
              out.status = res.statusCode;
              try {
                out.reason = JSON.parse(b).reason;
              } catch {
                /* no JSON */
              }
              resolve();
            });
            res.on('error', (e) => {
              out.error = (e as NodeJS.ErrnoException).code ?? e.message;
              resolve();
            });
          },
        );
        req.on('error', (e) => {
          out.error = (e as NodeJS.ErrnoException).code ?? e.message;
          if (out.error === 'ECONNREFUSED') refused = true;
          resolve();
        });
        req.on('timeout', () => req.destroy(new Error('client timeout')));
        req.end(body);
      }),
    );
  }
  await Promise.all(pending);
  agent.destroy();
  return outcomes;
}

export function summarize(outcomes: Outcome[]): Record<string, number> {
  const s: Record<string, number> = {};
  for (const o of outcomes) {
    const k = o.error ? `error:${o.error}` : o.status === 503 ? `503:${o.reason}` : String(o.status);
    s[k] = (s[k] ?? 0) + 1;
  }
  return s;
}
