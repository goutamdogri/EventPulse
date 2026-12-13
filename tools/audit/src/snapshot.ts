// I/O side of the audit: snapshots of Kafka offsets, ClickHouse events_raw, the Postgres metadata tables and the
// services' /debug/stats, plus the end-of-run facts (drain wait, run-scoped rows, DLQ records of the run, the
// committed log range read back and looked up in storage, the aggregate comparison). Read-only: nothing here writes.
//
// S4-F9: storage is ClickHouse events_raw (read under FINAL) and the sink is sink-clickhouse (group sink-clickhouse).
// Until then it was Postgres `events` and consumer-sink (group sink-postgres).

import { readFileSync, existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { Ch, loadChConfig } from '@eventpulse/clickhouse';
import { GROUP_SINK_CLICKHOUSE, createKafka, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { EventSerde, RegistryClient, SUBJECT_EVENTS_RAW, latestSchema } from '@eventpulse/schema';
import { parseMessage } from '@eventpulse/sink-common';
import type { RawMessage } from '@eventpulse/sink-common';
import { compareAggs, fetchAggregates, SourceNotAvailableError } from '@eventpulse/agg-queries';
import { classifyRecords, groupLag } from './checks.ts';
import type { ScannedRecord } from './checks.ts';
import type { AggCheck, ApiStats, IdemCounts, LogScan, PartitionOffsets, RunFacts, SinkStats, Snapshot } from './types.ts';

export const REPO = resolve(import.meta.dirname, '../../..');
/** The env file the audit falls back to for DATABASE_URL and CLICKHOUSE_* (the sink's: it talks to both). */
const SINK_ENV = resolve(REPO, 'services/sink-clickhouse/.env');

function envFile(path: string): Record<string, string> {
  if (!existsSync(path)) return {};
  const out: Record<string, string> = {};
  for (const line of readFileSync(path, 'utf8').split('\n')) {
    const m = /^([A-Z0-9_]+)=(.*)$/.exec(line.trim());
    if (m && m[2].trim()) out[m[1]] = m[2].trim();
  }
  return out;
}

export interface AuditConfig {
  topic: string;
  dlqTopic: string;
  group: string;
  databaseUrl: string;
  /** ClickHouse settings: process env first, then services/sink-clickhouse/.env. */
  chEnv: Record<string, string | undefined>;
  registryUrl: string;
  apiStatsUrl: string;
  sinkStatsUrls: string[];
  drainTimeoutS: number;
  resultsDir: string;
  /** Read back the committed range if it holds at most this many records (else J is skipped). */
  scanMax: number;
  /** Check M (aggregates): off, or on with this timeout for Path B to catch up. */
  agg: boolean;
  aggTimeoutS: number;
  aggWindows: string[];
}

export function loadAuditConfig(env = process.env): AuditConfig {
  const file = envFile(SINK_ENV);
  const databaseUrl = env.AUDIT_DATABASE_URL || env.DATABASE_URL || file.DATABASE_URL;
  if (!databaseUrl) throw new Error('No database URL: set AUDIT_DATABASE_URL or DATABASE_URL in services/sink-clickhouse/.env');
  return {
    topic: env.AUDIT_TOPIC || 'events.raw',
    dlqTopic: env.AUDIT_DLQ_TOPIC || 'events.dlq',
    group: env.AUDIT_GROUP || GROUP_SINK_CLICKHOUSE,
    databaseUrl,
    chEnv: { ...file, ...env },
    registryUrl: env.SCHEMA_REGISTRY_URL || file.SCHEMA_REGISTRY_URL || 'http://localhost:8081',
    apiStatsUrl: env.API_STATS_URL || 'http://localhost:8000/debug/stats',
    sinkStatsUrls: (env.SINK_STATS_URLS || 'http://localhost:8030/debug/stats')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean),
    drainTimeoutS: Number(env.AUDIT_DRAIN_TIMEOUT_S || 120),
    resultsDir: env.AUDIT_RESULTS_DIR || resolve(REPO, 'loadtests/results'),
    scanMax: Number(env.AUDIT_SCAN_MAX || 2_000_000),
    agg: !/^(0|false|off|no)$/i.test(env.AUDIT_AGG ?? 'on'),
    aggTimeoutS: Number(env.AUDIT_AGG_TIMEOUT_S || 90),
    aggWindows: (env.AUDIT_AGG_WINDOWS || '1m,1h,5m_s1m').split(',').map((s) => s.trim()).filter(Boolean),
  };
}

/** The API key k6 should use: API_KEY, else the first key in services/ingest-api/.env. */
export function defaultApiKey(env = process.env): string | undefined {
  return env.API_KEY || envFile(resolve(REPO, 'services/ingest-api/.env')).API_KEYS?.split(',')[0]?.split(':')[0]?.trim();
}

const kafka = () => createKafka({ ...loadKafkaClientConfig(process.env, 'eventpulse-audit'), logLevel: 'nothing' });
const chOf = (cfg: AuditConfig) => new Ch(loadChConfig(cfg.chEnv, 'eventpulse-audit'));

async function withAdmin<T>(fn: (a: ReturnType<ReturnType<typeof kafka>['admin']>) => Promise<T>): Promise<T> {
  const admin = kafka().admin();
  await admin.connect();
  try {
    return await fn(admin);
  } finally {
    await admin.disconnect();
  }
}

async function getJson(url: string, timeoutMs = 2000): Promise<any | null> {
  try {
    const r = await fetch(url, { signal: AbortSignal.timeout(timeoutMs) });
    return r.ok ? await r.json() : null;
  } catch {
    return null;
  }
}

async function kafkaState(cfg: AuditConfig) {
  return withAdmin(async (a) => {
    const toParts = (xs: any[]): PartitionOffsets[] =>
      xs.map((x) => ({ partition: x.partition, low: Number(x.low), high: Number(x.high) })).sort((p, q) => p.partition - q.partition);
    const raw = toParts(await a.fetchTopicOffsets(cfg.topic));
    const dlq = toParts(await a.fetchTopicOffsets(cfg.dlqTopic));
    const off = await a.fetchOffsets({ groupId: cfg.group, topics: [cfg.topic] });
    const committed = ((off[0]?.partitions ?? []) as any[]).map((p) => ({ partition: p.partition, offset: Number(p.offset) }));
    return { raw, dlq, committed };
  });
}

async function storageCounts(cfg: AuditConfig) {
  const ch = chOf(cfg);
  try {
    const [r] = await ch.query<{ final: string; stored: string }>('SELECT (SELECT count() FROM events_raw FINAL) AS final, (SELECT count() FROM events_raw) AS stored');
    return { rows_final: Number(r.final), rows_stored: Number(r.stored) };
  } finally {
    await ch.close();
  }
}

export async function takeSnapshot(cfg: AuditConfig): Promise<Snapshot> {
  const notes: string[] = [];
  const k = await kafkaState(cfg);
  const rows = await storageCounts(cfg);
  const client = new pg.Client({ connectionString: cfg.databaseUrl });
  await client.connect();
  let dlq_meta_rows: number | null = null;
  let outbox: { unpublished: number; oldest_age_s: number | null } | null = null;
  try {
    dlq_meta_rows = await client
      .query('select count(*) from dlq_meta')
      .then((r) => Number(r.rows[0].count))
      .catch(() => null);
    outbox = await client
      .query('select count(*)::int as n, extract(epoch from now() - min(created_at))::float8 as age from outbox where published_at is null')
      .then((r) => ({ unpublished: r.rows[0].n as number, oldest_age_s: r.rows[0].age === null ? null : Number(r.rows[0].age) }))
      .catch(() => null);
  } finally {
    await client.end();
  }

  const a = await getJson(cfg.apiStatsUrl);
  const api: ApiStats | null = a
    ? {
        url: cfg.apiStatsUrl,
        uptime_s: a.uptime_s,
        acked: a.producer?.acked ?? 0,
        failed: a.producer?.failed ?? 0,
        http_202: a.http?.by_status?.['202'] ?? 0,
        by503: a.http?.['503_by_reason'] ?? {},
        ...(a.idempotency?.by_result ? { idem: idemCounts(a.idempotency.by_result) } : {}),
      }
    : null;
  if (!api) notes.push(`API stats not reachable at ${cfg.apiStatsUrl}`);

  const sinks: SinkStats[] = [];
  for (const url of cfg.sinkStatsUrls) {
    // fresh=1: the sink reads its dedup-token hits from system.query_log before answering.
    const c = await getJson(`${url}${url.includes('?') ? '&' : '?'}fresh=1`, 5000);
    if (c?.raw) sinks.push({ url, uptime_s: c.uptime_s ?? 0, written: c.raw.rowsWritten ?? 0, dead_letters: c.raw.deadLetters ?? 0, token_dropped_rows: c.raw.dedup?.rows ?? 0 });
  }
  if (sinks.length === 0) notes.push('no sink-clickhouse /debug/stats (role raw) reachable');

  return { taken_at: new Date().toISOString(), topic: cfg.topic, dlq_topic: cfg.dlqTopic, group: cfg.group, ...k, db: { ...rows, dlq_meta_rows, outbox }, api, sinks, notes };
}

function idemCounts(b: Record<string, number>): IdemCounts {
  const n = (k: string) => Number(b[k] ?? 0);
  return { new: n('new'), replayed: n('replayed'), in_progress: n('in_progress'), payload_mismatch: n('payload_mismatch'), fail_open: n('fail_open'), fail_closed: n('fail_closed'), disabled: n('disabled') };
}

/** Poll the group lag until it is 0 or the timeout passes. Every wait is bounded. */
export async function waitDrained(cfg: AuditConfig, log: (s: string) => void): Promise<{ drained: boolean; lag: number; waitedS: number }> {
  const t0 = Date.now();
  let lag = Infinity;
  let lastPrint = 0;
  while (Date.now() - t0 < cfg.drainTimeoutS * 1000) {
    const k = await kafkaState(cfg);
    lag = groupLag(k.raw, k.committed);
    if (lag === 0) break;
    if (Date.now() - lastPrint > 5000) {
      log(`  waiting for the sink to drain: lag ${lag}`);
      lastPrint = Date.now();
    }
    await new Promise((r) => setTimeout(r, 1000));
  }
  return { drained: lag === 0, lag: Number.isFinite(lag) ? lag : -1, waitedS: Math.round((Date.now() - t0) / 1000) };
}

/** Distinct events of this run (event_id prefix = run id) under FINAL, their unmerged copies, and their freshness. */
export async function runRows(cfg: AuditConfig, runId: string) {
  const ch = chOf(cfg);
  try {
    const [r] = await ch.query<{ n: string; p50: number | null; p99: number | null }>(
      `SELECT count() AS n,
              quantile(0.5)(dateDiff('millisecond', received_at, inserted_at) / 1000) AS p50,
              quantile(0.99)(dateDiff('millisecond', received_at, inserted_at) / 1000) AS p99
         FROM events_raw FINAL WHERE startsWith(toString(event_id), {prefix:String})`,
      { prefix: `${runId}-` },
    );
    const [s] = await ch.query<{ n: string }>('SELECT count() AS n FROM events_raw WHERE startsWith(toString(event_id), {prefix:String})', { prefix: `${runId}-` });
    const n = Number(r.n);
    const f = (x: unknown) => (n === 0 || x === null || x === undefined || Number.isNaN(Number(x)) ? null : Number(Number(x).toFixed(3)));
    return { rows: n, copies: Number(s.n) - n, p50: f(r.p50), p99: f(r.p99) };
  } finally {
    await ch.close();
  }
}

/** DLQ records added between two snapshots: how many, and how many carry this run's event_id prefix. */
export async function dlqRecordsOfRun(cfg: AuditConfig, start: Snapshot, end: Snapshot, runId: string) {
  const total = end.dlq.reduce((a, p) => a + p.high, 0) - start.dlq.reduce((a, p) => a + p.high, 0);
  if (total <= 0) return { total: Math.max(0, total), run: 0 };
  let run = 0;
  const seen = await readRange(cfg.dlqTopic, start.dlq.map((p) => ({ partition: p.partition, from: p.high, to: end.dlq.find((e) => e.partition === p.partition)?.high ?? p.high })), (m) => {
    try {
      const id = JSON.parse(m.value?.toString() ?? '').event_id;
      if (typeof id === 'string' && id.toLowerCase().startsWith(`${runId}-`)) run++;
    } catch {
      /* not JSON (e.g. injected invalid-json poison): not from this run */
    }
  });
  return { total: Math.max(total, seen), run };
}

/** Reads [from, to) of each partition with a throw-away group (no commit). Returns how many records it saw. */
async function readRange(topic: string, ranges: { partition: number; from: number; to: number }[], onRecord: (m: RawMessage) => void, timeoutMs = 60_000): Promise<number> {
  const want = ranges.reduce((a, r) => a + Math.max(0, r.to - r.from), 0);
  if (want === 0) return 0;
  const from = new Map(ranges.map((r) => [r.partition, r.from]));
  const to = new Map(ranges.map((r) => [r.partition, r.to]));
  const consumer = kafka().consumer({ kafkaJS: { groupId: `eventpulse-audit-${randomUUID()}`, fromBeginning: true, autoCommit: false } });
  let seen = 0;
  await consumer.connect();
  try {
    await consumer.subscribe({ topics: [topic] });
    const seeked = new Set<number>();
    await consumer.run({
      eachMessage: async ({ partition, message }) => {
        const off = Number(message.offset);
        if (off < (from.get(partition) ?? 0) || off >= (to.get(partition) ?? 0)) return;
        seen++;
        onRecord({ partition, offset: message.offset, key: message.key ?? null, value: message.value ?? null, headers: message.headers as Record<string, unknown> });
      },
    });
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline && seen < want) {
      for (const tp of consumer.assignment()) {
        if (seeked.has(tp.partition)) continue;
        consumer.seek({ topic, partition: tp.partition, offset: String(from.get(tp.partition) ?? 0) });
        seeked.add(tp.partition);
      }
      await new Promise((r) => setTimeout(r, 200));
    }
  } finally {
    await consumer.disconnect();
  }
  return seen;
}

/**
 * UUIDs per lookup query. A query parameter travels as one HTTP form field, which ClickHouse caps at
 * http_max_field_value_size (128 KiB by default): 5000 UUIDs (~40 bytes each, quoted, in the array literal) were
 * ~195 KiB and every read-back failed ("HTML Form Exception: Field value too long"), so J was always skipped.
 * 1000 is ~40 KiB.
 */
export const LOOKUP_CHUNK = 1000;

const committedAt = (s: Snapshot, partition: number) => {
  const c = s.committed.find((x) => x.partition === partition)?.offset ?? -1;
  return c >= 0 ? c : (s.raw.find((p) => p.partition === partition)?.low ?? 0);
};

/**
 * Check J's evidence (S4-F9): every record the group committed during the run, decoded like the sink decodes it,
 * then looked up: in events_raw under FINAL by (tenant_id, event_id), in dlq_meta by its source partition and
 * offset. Exact whatever the merges did meanwhile: a key is either there or not.
 */
export async function scanCommitted(cfg: AuditConfig, start: Snapshot, end: Snapshot, runId: string): Promise<LogScan> {
  const ranges = end.raw.map((p) => ({ partition: p.partition, from: committedAt(start, p.partition), to: committedAt(end, p.partition) }));
  const committed = ranges.reduce((a, r) => a + Math.max(0, r.to - r.from), 0);
  const empty: LogScan = { committed_records: committed, read: 0, first_copies_stored: 0, extra_copies: 0, conflicting_copies: 0, dead_lettered: 0, missing: 0, missing_sample: [], run_tenants: [], run_from: null, run_to: null, complete: false };
  if (committed > cfg.scanMax) return { ...empty, note: `the committed range holds ${committed} records, more than AUDIT_SCAN_MAX (${cfg.scanMax})` };
  const retentionCut = ranges.filter((r) => (end.raw.find((p) => p.partition === r.partition)?.low ?? 0) > r.from);
  if (retentionCut.length) return { ...empty, note: `retention deleted part of the committed range on partition(s) ${retentionCut.map((r) => r.partition).join(', ')}` };

  const serde = new EventSerde(new RegistryClient({ url: cfg.registryUrl, timeoutMs: 5000 }), { subject: SUBJECT_EVENTS_RAW, schema: latestSchema(SUBJECT_EVENTS_RAW).parsed });
  const raw: RawMessage[] = [];
  const read = await readRange(cfg.topic, ranges, (m) => raw.push(m), Math.max(60_000, committed / 50));
  await serde.prefetch(raw.map((m) => m.value));
  const records: ScannedRecord[] = raw.map((m) => {
    const r = parseMessage(m, { serde, acceptJson: true });
    if (!r.ok) return { partition: m.partition, offset: Number(m.offset) };
    return { partition: m.partition, offset: Number(m.offset), tenant: r.row.tenant_id, eventId: r.row.event_id.toLowerCase(), content: r.row.content_hash.toString('hex'), occurredAt: r.row.occurred_at };
  });

  // Which keys are stored (FINAL), which source offsets are dead-lettered.
  const stored = new Set<string>();
  const ch = chOf(cfg);
  try {
    const ids = [...new Set(records.filter((r) => r.eventId).map((r) => r.eventId!))];
    for (let i = 0; i < ids.length; i += LOOKUP_CHUNK) {
      const rows = await ch.query<{ t: string; id: string }>('SELECT DISTINCT tenant_id AS t, toString(event_id) AS id FROM events_raw FINAL WHERE event_id IN {ids:Array(UUID)}', { ids: ids.slice(i, i + LOOKUP_CHUNK) });
      for (const x of rows) stored.add(`${x.t}|${x.id}`);
    }
  } finally {
    await ch.close();
  }
  const dead = new Set<string>();
  const client = new pg.Client({ connectionString: cfg.databaseUrl });
  await client.connect();
  try {
    for (const r of ranges) {
      if (r.to <= r.from) continue;
      const rows = await client.query('select source_offset from dlq_meta where source_topic = $1 and source_partition = $2 and source_offset >= $3 and source_offset < $4', [cfg.topic, r.partition, r.from, r.to]);
      for (const x of rows.rows) dead.add(`${r.partition}:${x.source_offset}`);
    }
  } finally {
    await client.end();
  }

  const c = classifyRecords(records, stored, dead);
  const run = records.filter((r) => r.eventId?.startsWith(`${runId}-`));
  const times = run.map((r) => Date.parse(r.occurredAt!)).filter(Number.isFinite);
  return {
    committed_records: committed,
    read,
    ...c,
    run_tenants: [...new Set(run.map((r) => r.tenant!))].sort(),
    run_from: times.length ? new Date(Math.min(...times)).toISOString() : null,
    run_to: times.length ? new Date(Math.max(...times)).toISOString() : null,
    complete: read === committed,
    ...(read === committed ? {} : { note: `read ${read} of ${committed} committed records back from the log` }),
  };
}

const MIN = 60_000;
const HOUR = 60 * MIN;

/**
 * Check M (S4-F9): Path B (agg_* tables, the processor's output) equals the SQL reference over events_raw, for the
 * run's tenants, every window spec, every window touched by the run. Path B is eventually consistent (throttled early
 * emissions, final on the watermark), so it is polled until equal or AUDIT_AGG_TIMEOUT_S.
 */
export async function compareRunAggregates(cfg: AuditConfig, scan: LogScan | null, log: (s: string) => void): Promise<AggCheck> {
  if (!cfg.agg) return { status: 'skipped', detail: 'AUDIT_AGG=off' };
  if (!scan || !scan.run_from || !scan.run_to || scan.run_tenants.length === 0) return { status: 'skipped', detail: 'no events of this run read back from the log' };
  const from = new Date(Math.floor(Date.parse(scan.run_from) / HOUR) * HOUR - 5 * MIN); // sliding windows starting before the first event
  const to = new Date(Math.floor(Date.parse(scan.run_to) / HOUR) * HOUR + HOUR);
  const ch = chOf(cfg);
  const deadline = Date.now() + cfg.aggTimeoutS * 1000;
  try {
    for (let attempt = 1; ; attempt++) {
      let windows = 0;
      let differing = 0;
      const where: string[] = [];
      for (const tenant of scan.run_tenants) {
        for (const window of cfg.aggWindows) {
          const q = { tenant, window, from, to };
          const [ref, pb] = await Promise.all([fetchAggregates(ch, 'reference', q), fetchAggregates(ch, 'path-b', q)]);
          const res = compareAggs(ref, pb);
          windows += res.leftWindows;
          differing += res.diffs.length;
          if (!res.equal) where.push(`${tenant} ${window}: ${res.diffs.length}`);
        }
      }
      const range = `[${from.toISOString()}, ${to.toISOString()}) for ${scan.run_tenants.length} tenant(s), windows ${cfg.aggWindows.join(',')}`;
      if (differing === 0) return { status: 'ok', windows, differing, detail: `${windows} window(s) of Path B == the SQL reference ${range}` };
      if (Date.now() >= deadline) return { status: 'different', windows, differing, detail: `${differing} of ${windows} window(s) differ after ${cfg.aggTimeoutS}s (${where.join('; ')}) ${range}: processor behind or stopped, or a Path B bug (make agg-compare-all)` };
      if (attempt === 1) log(`  waiting for Path B to match the reference: ${differing} window(s) differ`);
      await new Promise((r) => setTimeout(r, 3000));
    }
  } catch (e) {
    if (e instanceof SourceNotAvailableError) return { status: 'skipped', detail: e.message };
    return { status: 'skipped', detail: `aggregate comparison failed: ${(e as Error).message}` };
  } finally {
    await ch.close();
  }
}

/**
 * Other traffic through the API during the run (Stage 7 step 1a): events stored under FINAL that the API received
 * between the two snapshots and that are not this run's (event_id prefix), per tenant. The query-api freshness
 * prober (tenant __probe, one event every PROBE_INTERVAL_MS) and later the canary send them while k6 runs; the API's
 * acked counter and the Kafka offsets include them, k6's 202s do not. Checks B and D subtract them, and the report
 * names them. A counting bug or a lost response has no stored row of another tenant behind it, so it still fails B.
 */
export async function otherTraffic(cfg: AuditConfig, start: Snapshot, end: Snapshot, runId: string): Promise<{ rows: number; by_tenant: Record<string, number> }> {
  const ch = chOf(cfg);
  try {
    const rows = await ch.query<{ t: string; n: string }>(
      `SELECT tenant_id AS t, count() AS n
         FROM events_raw FINAL
        WHERE received_at >= parseDateTime64BestEffort({from:String}, 3) AND received_at <= parseDateTime64BestEffort({to:String}, 3)
          AND NOT startsWith(toString(event_id), {prefix:String})
        GROUP BY tenant_id ORDER BY tenant_id`,
      { from: start.taken_at, to: end.taken_at, prefix: `${runId}-` },
    );
    const by_tenant = Object.fromEntries(rows.map((r) => [r.t, Number(r.n)]));
    return { rows: Object.values(by_tenant).reduce((a, n) => a + n, 0), by_tenant };
  } finally {
    await ch.close();
  }
}

export async function runFacts(cfg: AuditConfig, start: Snapshot, end: Snapshot, runId: string, drain: { drained: boolean; lag: number; waitedS: number }, log: (s: string) => void = () => undefined): Promise<RunFacts> {
  const rows = await runRows(cfg, runId);
  let other: RunFacts['other_traffic'] = null;
  try {
    other = await otherTraffic(cfg, start, end, runId);
  } catch (e) {
    log(`  note: counting other traffic during the run failed: ${(e as Error).message}`);
  }
  const dlq = await dlqRecordsOfRun(cfg, start, end, runId);
  let scan: LogScan | null = null;
  try {
    scan = await scanCommitted(cfg, start, end, runId);
  } catch (e) {
    log(`  note: reading the committed range back failed: ${(e as Error).message}`);
  }
  const agg = await compareRunAggregates(cfg, scan, log);
  return {
    run_id: runId,
    other_traffic: other,
    rows_distinct: rows.rows,
    copies_unmerged: rows.copies,
    freshness_p50_s: rows.p50,
    freshness_p99_s: rows.p99,
    dlq_new_total: dlq.total,
    dlq_run: dlq.run,
    lag_end: drain.lag,
    drained: drain.drained,
    drain_waited_s: drain.waitedS,
    log: scan,
    agg,
  };
}

