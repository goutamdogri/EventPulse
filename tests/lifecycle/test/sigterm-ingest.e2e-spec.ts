// S7-F1 Test plan row "Graceful shutdown" (step 1b): constant load against one ingest-api, SIGTERM mid-run.
// Every request is either 202 (and that event IS in the Kafka log: the 202 promise) or 503 shutting_down; once the
// server stops accepting, a new connection is refused (a load balancer sends the client elsewhere) but no connection
// is ever reset mid-request; readiness is 503 from the first moment; the process exits 0 within the deadline after the
// phases drain_http and close_app.
import { randomUUID } from 'node:crypto';
import { createTopicNamed, deleteTopic, readTopic } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { constantLoad, summarize } from '../src/load.js';
import { envTest, logHas, sleep, spawnSvc, waitReady } from '../src/procs.js';
import type { Proc } from '../src/procs.js';

let topic = '';
let api: Proc | undefined;
afterAll(async () => {
  await api?.kill();
  if (topic) await deleteTopic(topic);
});

describe('SIGTERM under load (ingest-api)', () => {
  it('[S7-F1.sigterm-ingest] 300 req/s, SIGTERM at 2.5 s: only 202 or 503 shutting_down, zero resets, every 202 in the log, exit 0 within the deadline', async () => {
    topic = await createTopicNamed(`lifecycle-sigterm-${randomUUID().slice(0, 8)}`, 6);
    const apiKey = envTest('ingest-api').API_KEYS.split(',')[0].split(':')[0];
    api = spawnSvc('ingest-api', {
      DATABASE_URL: process.env.DATABASE_URL!,
      AUTH_SOURCE: 'env',
      API_KEYS: envTest('ingest-api').API_KEYS,
      KAFKA_TOPIC: topic,
      SERIALIZATION: 'json', // the log is read back below without a registry decode
      RATE_LIMIT_ENABLED: 'false',
      IDEM_ENABLED: 'false',
      SALTING: 'false',
      SHUTDOWN_DEADLINE_MS: '15000',
      SHUTDOWN_DRAIN_TIMEOUT_MS: '5000',
    });
    await waitReady(api);
    const p = api;

    const load = constantLoad({ port: p.port, apiKey, rate: 300, durationMs: 6_000 });
    await sleep(2_500);
    const termAt = Date.now();
    p.proc.kill('SIGTERM');
    // readiness turns false at once (the server still answers while it drains)
    const readyAfterTerm = await p.status('/readyz').catch(() => 'closed' as const);
    const outcomes = await load;
    const { code, signal } = await p.exited;
    const exitMs = Date.now() - termAt;
    const summary = summarize(outcomes);
    process.stderr.write(`[sigterm-ingest] ${JSON.stringify(summary)} exit=${code} after ${exitMs} ms\n`);

    expect([503, 'closed']).toContain(readyAfterTerm);
    expect(signal).toBeNull();
    expect(code).toBe(0);
    expect(exitMs).toBeLessThan(15_000);
    // only 202, 503 shutting_down, or a refused NEW connection after the server closed
    const bad = outcomes.filter((o) => !(o.status === 202 || (o.status === 503 && o.reason === 'shutting_down') || o.error === 'ECONNREFUSED'));
    expect(bad, JSON.stringify(bad.slice(0, 5))).toEqual([]);
    expect(outcomes.filter((o) => o.error === 'ECONNRESET' || o.error === 'socket hang up')).toEqual([]);
    const accepted = outcomes.filter((o) => o.status === 202);
    expect(accepted.length).toBeGreaterThan(600); // the 2.5 s before the signal at 300/s, at least
    // every 202 is in the log
    const ids = new Set(accepted.map((o) => o.eventId));
    const records = await readTopic(topic, 30_000, (rs) => rs.length >= ids.size);
    const logged = new Set(records.map((r) => JSON.parse(String(r.value)).event_id as string));
    const missing = [...ids].filter((id) => !logged.has(id));
    expect(missing, `${missing.length} acknowledged events missing from the log`).toEqual([]);
    // the shutdown went through its phases
    expect(logHas(p, /shutting down \(readiness false/)).toBe(true);
    expect(logHas(p, /shutdown phase drain_http: done/)).toBe(true);
    expect(logHas(p, /shutdown phase close_app: done/)).toBe(true);
    expect(logHas(p, /shutdown complete in \d+ ms: exiting 0/)).toBe(true);
  });
});
