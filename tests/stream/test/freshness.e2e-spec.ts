// S4-F8 e2e: END-TO-END FRESHNESS on a running pipeline (all on throw-away topics and the test databases):
//   ingest-api -> topic -> sink-clickhouse (raw, agg) + processor -> ClickHouse <- query-api (prober on)
// The prober sends a marker every second as tenant __probe and measures when each path shows it. 60 s of samples;
// p50 / p99 per path are written to docs/generated/freshness.json. The 5 s target is CHECKED AND REPORTED, not a gate
// (it depends on the machine); the test asserts that every path was measured and nothing timed out.
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseEnv } from 'node:util';
import { randomUUID } from 'node:crypto';
import { PROBE_TENANT } from '@eventpulse/tenant-auth';
import { spawnApi, waitApiReady } from '../../correctness/src/api-process.js';
import type { ApiProcess } from '../../correctness/src/api-process.js';
import { spawnQueryApi, waitReady } from '../../../services/query-api/test/helpers.js';
import type { QueryApiProcess } from '../../../services/query-api/test/helpers.js';
import { createTopic, deleteTopic, sleep, spawnChSink, spawnProcessor, waitChSinkReady, waitProcessorReady } from '../src/processes.js';
import type { ChSinkProcess, ProcessorProcess } from '../src/processes.js';

const TARGET_P99_S = 5;
const qenv = parseEnv(readFileSync(resolve(import.meta.dirname, '../../../services/query-api/.env.test'), 'utf8')) as Record<string, string>;
const topics: string[] = [];
let ingest: ApiProcess;
let sink: ChSinkProcess;
let proc: ProcessorProcess;
let query: QueryApiProcess;

afterAll(async () => {
  for (const p of [query, ingest, proc, sink]) {
    if (p && p.proc.exitCode === null && p.proc.signalCode === null) p.proc.kill('SIGTERM');
  }
  await sleep(1500);
  for (const t of topics) await deleteTopic(t);
});

describe('end-to-end freshness (the active prober)', () => {
  it('[G18.freshness] 60 s of markers: every path measured, none timed out; p50 / p99 reported against the 5 s target', async () => {
    const id = randomUUID().slice(0, 8);
    const src = await createTopic(3);
    const agg = await createTopic(3);
    const late = await createTopic(1);
    const dlq = await createTopic(1);
    topics.push(src, agg, late, dlq);
    const probeKey = `kprobe_${randomUUID()}`;

    ingest = spawnApi({ KAFKA_TOPIC: src, API_KEYS: `${probeKey}:${PROBE_TENANT}`, AUTH_SOURCE: 'env' });
    sink = spawnChSink({ SINK_ROLES: 'raw,agg', CONSUMER_TOPIC: src, CONSUMER_GROUP_ID: `fresh-raw-${id}`, AGG_TOPIC: agg, AGG_GROUP_ID: `fresh-agg-${id}`, DLQ_TOPIC: dlq, DEDUP_POLL_MS: '0' });
    proc = spawnProcessor({ CONSUMER_TOPIC: src, CONSUMER_GROUP_ID: `fresh-proc-${id}`, DLQ_TOPIC: dlq, LATE_TOPIC: late, AGG_TOPIC: agg, TIMER_TICK_MS: '200' });
    await Promise.all([waitApiReady(ingest), waitChSinkReady(sink), waitProcessorReady(proc)]);
    query = spawnQueryApi({
      ...qenv,
      AUTH_SOURCE: 'env',
      API_KEYS: `${probeKey}:${PROBE_TENANT}`,
      FRESHNESS_PROBE: 'true',
      PROBE_INGEST_URL: `http://localhost:${ingest.port}`,
      PROBE_API_KEY: probeKey,
      PROBE_INTERVAL_MS: '1000',
      PROBE_TIMEOUT_MS: '20000',
    });
    await waitReady(query);

    // At least 60 s AND 30 rounds: a round waits for its slowest path (~2 s), so a fixed 62 s gave 29 or 30 rounds
    // depending on the run (29 at the Stage 5 close-out). Up to 120 s; the assertions below still need 30.
    await sleep(62_000);
    let f = (await query.get('/v1/freshness', probeKey)).body;
    for (let waited = 62_000; f.rounds < 30 && waited < 120_000; waited += 1_000) {
      await sleep(1_000);
      f = (await query.get('/v1/freshness', probeKey)).body;
    }
    const m = await (await fetch(`http://localhost:${query.port}/metrics`)).text();
    const report = {
      generatedAt: new Date().toISOString(),
      note: 'tests/stream/test/freshness.e2e-spec.ts: 60 s, one marker per second, one machine (docker compose); seconds from the POST to ingest-api until the marker is counted',
      target_p99_s: TARGET_P99_S,
      rounds: f.rounds,
      paths: Object.fromEntries(Object.entries(f.paths as Record<string, any>).map(([k, v]) => [k, { ...v, meets_target: v.p99_s !== null && v.p99_s <= TARGET_P99_S }])),
    };
    mkdirSync(resolve(import.meta.dirname, '../../../docs/generated'), { recursive: true });
    writeFileSync(resolve(import.meta.dirname, '../../../docs/generated/freshness.json'), `${JSON.stringify(report, null, 2)}\n`);
    console.info(`[freshness] ${JSON.stringify(report.paths)}`);

    expect(f.enabled).toBe(true);
    expect(f.rounds).toBeGreaterThanOrEqual(30);
    for (const path of ['processor', 'mv', 'raw']) {
      expect(f.paths[path].samples, path).toBeGreaterThanOrEqual(30);
      expect(f.paths[path].timeouts, path).toBe(0);
    }
    expect(m).toMatch(/ep_freshness_seconds_count\{path="processor"\} [1-9]/);
  }, 240_000); // start-up + 60 s of markers, up to 120 s until 30 rounds
});
