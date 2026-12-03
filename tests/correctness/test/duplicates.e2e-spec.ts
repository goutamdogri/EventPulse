// S3-F3: duplicates are counted and visible at every layer, never silently swallowed (S4-F9: storage is ClickHouse).
//
// A real pipeline on throw-away topics and the TEST databases: ingest-api (child process, Redis db 15) -> Kafka ->
// sink-clickhouse (child process) -> events_raw. Where each kind of copy stops, and where it is counted:
//   - the same request again (same key):  stopped at the API (ep_idem_requests_total{result="replayed"}), never in Kafka
//   - a re-read batch (same boundaries):   dropped by ClickHouse (dedup token), counted by the sink
//                                          (ep_ch_sink_rows_deduplicated_total, /debug/stats dedup.rows)
//   - any other copy in the log:           stored, then collapsed by the ReplacingMergeTree merge; visible as rows as
//                                          stored minus rows under FINAL until then; counted by the audit (check G,
//                                          from the log) and never in the answer of a correct (FINAL) query
// The last two tests run the real audit (tools/audit) against this isolated pipeline and require the unexplained
// difference (check J) to be 0.
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { postEvent, spawnApi, waitApiReady } from '../src/api-process.js';
import type { ApiProcess } from '../src/api-process.js';
import {
  StoreProbe,
  createTopic,
  deleteTopic,
  fixedEvents,
  fullyCommitted,
  produceFixed,
  resetGroupOffsets,
  rawStats,
  sleep,
  spawnSink,
  waitFor,
  waitReady,
  withAdmin,
} from '../src/harness.js';
import type { FixedEvent, SinkProcess } from '../src/harness.js';

const N = 300;
const logTotal = async (topic: string) => (await withAdmin((a) => a.fetchTopicOffsets(topic))).reduce((s, p) => s + Number(p.high), 0);

describe('S3-F3 duplicates are counted at the layer that stopped them', () => {
  const store = new StoreProbe();
  const tenant = `dup_${randomUUID().slice(0, 8)}`;
  const apiKey = `key_${tenant}`;
  const group = `dup-${randomUUID()}`;
  let topic: string;
  let dlqTopic: string;
  let sink: SinkProcess;
  const apis: ApiProcess[] = [];
  const events: FixedEvent[] = fixedEvents(N, 'dup');

  const startApi = async (env: Record<string, string> = {}) => {
    const api = spawnApi({ KAFKA_TOPIC: topic, API_KEYS: `${apiKey}:${tenant}`, IDEM_KEY_PREFIX: `dup${randomUUID().slice(0, 6)}`, ...env });
    apis.push(api);
    await waitApiReady(api);
    return api;
  };
  const sendAll = async (api: ApiProcess, evs: FixedEvent[], key = (e: FixedEvent) => `k-${e.event_id}`) => {
    const statuses: Record<string, number> = {};
    for (const e of evs) {
      const r = await postEvent(api, apiKey, e, key(e));
      const s = `${r.status}${r.headers?.get('idempotent-replayed') ? '-replayed' : ''}`;
      statuses[s] = (statuses[s] ?? 0) + 1;
    }
    return statuses;
  };
  const drained = () => waitFor(async () => fullyCommitted(group, topic), 60_000, 'sink drained');
  const sinkEnv = () => ({ CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: group, DLQ_TOPIC: dlqTopic, CH_BATCH_MAX_ROWS: '100' });

  beforeAll(async () => {
    topic = await createTopic(6);
    dlqTopic = await createTopic(3);
    sink = spawnSink(sinkEnv());
    await waitReady(sink);
  }, 120_000);

  afterAll(async () => {
    await Promise.all([...apis.map((a) => a.stop()), sink?.stop()]);
    await deleteTopic(topic);
    await deleteTopic(dlqTopic);
    await store.cleanup(tenant, { dlqTopic });
    await store.end();
  });

  it('[G9.replay-api] the same N events sent 3 times with the same keys: N in Kafka, 2N stopped at the API, 0 at the sink', async () => {
    const api = await startApi();
    for (let round = 0; round < 3; round++) {
      const st = await sendAll(api, events);
      expect(st, `round ${round}`).toEqual(round === 0 ? { '202': N } : { '202-replayed': N });
    }
    await drained();
    const a = await api.stats();
    const s = await rawStats(sink);
    expect(await logTotal(topic)).toBe(N);
    expect(a.idempotency.by_result).toMatchObject({ new: N, replayed: 2 * N });
    expect(s).toMatchObject({ rowsWritten: N, deadLetters: 0 });
    expect(s.dedup.rows).toBe(0);
    expect(await store.countTenant(tenant)).toBe(N);
    expect(await store.storedCopies(tenant)).toBe(N); // nothing reached storage twice
    await api.stop();
  });

  it('[G9.redelivered] API dedup off: the same N twice more reach Kafka (3N); one row per event under FINAL, the event unchanged; the 2N copies are visible until merged, then gone', async () => {
    // A resend through the API is a new request: the same event with a LATER received_at. ClickHouse keeps the copy
    // inserted last, so only received_at may move (to one of the resends' request times); the event itself may not.
    const before = await store.fingerprint(tenant, { receivedAt: false });
    const t0 = Date.now();
    const api = await startApi({ IDEM_ENABLED: 'false' });
    for (let round = 0; round < 2; round++) expect(await sendAll(api, events)).toEqual({ '202': N });
    await drained();
    expect(await logTotal(topic)).toBe(3 * N);
    expect((await api.stats()).idempotency.by_result.disabled).toBe(2 * N);
    expect((await rawStats(sink)).rowsWritten).toBe(3 * N); // every copy reached the sink (new offsets, new batches)
    expect(await store.fingerprint(tenant, { receivedAt: false })).toEqual(before); // what a correct query sees: the same events
    for (const r of await store.rows(tenant)) expect(r.received_at.getTime()).toBeLessThanOrEqual(Date.now()); // a real request time
    expect((await store.rows(tenant)).some((r) => r.received_at.getTime() >= t0 - 5)).toBe(true); // the later copies won
    const copies = (await store.storedCopies(tenant)) - N;
    expect(copies).toBeGreaterThanOrEqual(0);
    expect(copies).toBeLessThanOrEqual(2 * N);
    await store.optimize();
    expect(await store.storedCopies(tenant)).toBe(N); // collapsed by the merge
    console.info(`[G9.redelivered] 2N = ${2 * N} copies in the log: ${copies} still stored as copies before the merge, 0 after`);
    await api.stop();
  });

  it('[G9.reprocessed] the log consumed again from the start: every record written again; dropped by token or collapsed, storage under FINAL unchanged', async () => {
    // The log holds the copies of G9.redelivered (other received_at): compare the events, not which copy won.
    const before = await store.fingerprint(tenant, { receivedAt: false });
    await sink.stop();
    await resetGroupOffsets(group, topic, 'earliest');
    sink = spawnSink(sinkEnv());
    await waitReady(sink);
    await waitFor(async () => (await rawStats(sink)).rowsWritten >= 3 * N && (await fullyCommitted(group, topic)), 60_000, 'replayed');
    await sleep(2500); // query_log is flushed every 2 s
    const s = await rawStats(sink);
    expect(s.rowsWritten).toBe(3 * N);
    // The live run was cut into batches by time, the re-read backlog by size: some batches match (dropped, counted),
    // the others are stored as copies. Either way: never more stored copies than records re-read.
    const copies = (await store.storedCopies(tenant)) - N;
    expect(s.dedup.rows + copies).toBeLessThanOrEqual(3 * N);
    expect(await store.fingerprint(tenant, { receivedAt: false })).toEqual(before);
    await store.optimize();
    expect(await store.storedCopies(tenant)).toBe(N);
    console.info(`[G9.reprocessed] ${3 * N} records re-read: ${s.dedup.rows} dropped by their token (${s.dedup.blocks} blocks), ${copies} stored as copies until the merge`);
  });

  it('[G9.conflict] same (tenant, event_id) with other content: still one row under FINAL; the later copy wins (last write wins, documented)', async () => {
    const changed = { ...events[0], payload: { i: 'changed' } };
    await produceFixed(topic, tenant, [changed]);
    await drained();
    expect(await store.countTenant(tenant)).toBe(N);
    const fp = await store.fingerprint(tenant);
    expect(fp.rows).toBe(fp.distinct);
    expect((await store.get(tenant, events[0].event_id))?.payload).toEqual({ i: 'changed' });
  });

  it('[G9.metrics-present] every catalogue series exists on /metrics of the API and the sink', async () => {
    const api = await startApi();
    const am = await (await fetch(api.url('/metrics'))).text();
    for (const r of ['new', 'replayed', 'in_progress', 'payload_mismatch', 'fail_open', 'fail_closed', 'disabled']) {
      expect(am, r).toContain(`ep_idem_requests_total{result="${r}"}`);
    }
    for (const name of ['ep_idem_complete_failures_total', 'ep_idem_redis_latency_seconds', 'ep_idem_redis_errors_total']) expect(am).toContain(name);
    const sm = await sink.metrics();
    for (const name of ['ep_ch_sink_rows_inserted_total', 'ep_ch_sink_rows_deduplicated_total', 'ep_ch_sink_dedup_token_hits_total', 'ep_ch_sink_dlq_total', 'ep_ch_sink_consumer_lag']) {
      expect(sm, name).toContain(`# TYPE ${name}`);
    }
    const st = await rawStats(sink);
    expect(Object.keys(st)).toEqual(expect.arrayContaining(['rowsWritten', 'deadLetters', 'dedup']));
    expect(Object.keys(st.dedup)).toEqual(expect.arrayContaining(['blocks', 'rows']));
    await api.stop();
  });

  // --- The real audit (tools/audit) against this isolated pipeline -------------------------------------------------
  function audit(api: ApiProcess, env: Record<string, string>) {
    const results = mkdtempSync(join(tmpdir(), 'ep-audit-'));
    const r = spawnSync(process.execPath, [resolve(import.meta.dirname, '../../../tools/audit/src/cli.ts'), 'run'], {
      encoding: 'utf8',
      env: {
        ...process.env,
        AUDIT_TOPIC: topic,
        AUDIT_DLQ_TOPIC: dlqTopic,
        AUDIT_GROUP: group,
        AUDIT_DATABASE_URL: process.env.DATABASE_URL,
        AUDIT_AGG: 'off', // no processor in this isolated pipeline
        API_STATS_URL: api.url('/debug/stats'),
        SINK_STATS_URLS: `http://localhost:${sink.port}/debug/stats`,
        AUDIT_RESULTS_DIR: results,
        AUDIT_DRAIN_TIMEOUT_S: '60',
        BASE_URL: api.url(''),
        API_KEY: apiKey,
        RATE: '100',
        DURATION: '10s',
        ...env,
      },
      timeout: 180_000,
    });
    const runId = /run ([0-9a-f]{8})/.exec(r.stderr)?.[1];
    if (!runId) throw new Error(`audit did not start: ${r.stderr}\n${r.stdout}`);
    const result = JSON.parse(readFileSync(join(results, runId, 'audit-result.json'), 'utf8'));
    return { exit: r.status, stdout: r.stdout, result, check: (id: string) => result.checks.find((c: any) => c.id === id) };
  }

  it('[G9.audit-resend] audit with 20% resends: RECONCILED, resends stopped at the API (K), unexplained difference 0 (J)', async () => {
    const api = await startApi();
    const a = audit(api, { RESEND_FRACTION: '0.2' });
    console.info(a.stdout);
    expect(a.exit, a.stdout).toBe(0);
    expect(a.check('J')).toMatchObject({ status: 'ok' });
    expect(a.result.numbers.unexplained).toBe(0);
    expect(a.result.numbers.api_replayed_delta).toBeGreaterThan(0);
    expect(a.result.numbers.api_replayed_delta).toBe(a.result.numbers.replayed_202_k6);
    expect(a.check('B')).toMatchObject({ status: 'ok' });
    expect(a.check('D')).toMatchObject({ status: 'ok' }); // no extra copy reached Kafka
    await api.stop();
  }, 240_000);

  it('[G9.audit-redelivered] audit with resends and API dedup OFF: every extra copy in the log is accounted for (J = 0)', async () => {
    const api = await startApi({ IDEM_ENABLED: 'false' });
    const a = audit(api, { RESEND_FRACTION: '0.2' });
    console.info(a.stdout);
    expect(a.exit, a.stdout).toBe(0);
    expect(a.check('D')).toMatchObject({ status: 'finding' }); // the resends are in the log
    expect(a.result.numbers.written_not_acked).toBe(a.result.numbers.resends_sent);
    expect(a.result.numbers.extra_copies).toBe(a.result.numbers.resends_sent);
    expect(a.check('J')).toMatchObject({ status: 'ok' });
    expect(a.result.numbers.unexplained).toBe(0);
    await api.stop();
    await sleep(100);
  }, 240_000);
});
