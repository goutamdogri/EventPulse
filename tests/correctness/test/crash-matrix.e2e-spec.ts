// The crash matrix (S3-F2, later the raw material of docs/delivery-guarantees.md).
// For every registered crash point: SIGKILL there, restart without the fault, drain, audit. Writes
// docs/generated/crash-matrix.json and .md, then asserts the guarantees row by row.
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { CRASH_POINTS } from '@eventpulse/fault-injector';
import { StoreProbe } from '../src/harness.js';
import { renderMarkdown } from '../src/crash-matrix/report.js';
import type { CrashResult } from '../src/crash-matrix/report.js';
import { REPLAY_CRASH_MARKED, SCENARIOS } from '../src/crash-matrix/scenarios.js';

const OUT = resolve(import.meta.dirname, '../../../docs/generated');
// CRASH_MATRIX_ONLY=raw-sink:after-insert-before-commit,... runs a subset (the files are only written for a full run).
const only = (process.env.CRASH_MATRIX_ONLY ?? '').split(',').filter(Boolean);
const points = CRASH_POINTS.filter((p) => only.length === 0 || only.includes(p.name));

/** What each point must show, beyond "nothing lost, nothing stored twice" (checked for every point). */
const EXPECT: Record<string, (r: CrashResult) => void> = {
  // S4-F9: the Postgres sink's consumer:* points were retired with it; the raw sink's raw-sink:* rows (below the
  // processor rows) cover the same steps of the commit protocol against ClickHouse.
  // Key inflight, nothing produced: retries get 409 until the inflight TTL, then the event is produced ONCE.
  'api:before-produce': (r) => {
    expect(r.duplicatesProduced).toBe(0);
    expect(r.duplicatesProcessed).toBe(0);
  },
  // Produced but the key is still inflight: after the TTL the retry produces a SECOND copy (the gap of API
  // idempotency); ClickHouse stores it as a copy that FINAL hides and the merge removes (0 if merged already).
  'api:after-produce-before-complete': (r) => {
    expect(r.duplicatesProduced).toBe(1);
    expect(r.duplicatesProcessed).toBeLessThanOrEqual(1);
  },
  // DLQ record acked, no dlq_meta row: re-read, published again (a DLQ duplicate), indexed ONCE.
  'dlq:after-dlq-publish-before-meta': (r) => expect(r.duplicatesProduced).toBeGreaterThanOrEqual(1),
  // DLQ record + dlq_meta row, offset not committed: published again; the second index insert hits the unique source
  // key, so dlq_meta still has one row per poison record (the scenario fails otherwise).
  'dlq:after-meta-before-commit': (r) => {
    expect(r.duplicatesProduced).toBeGreaterThanOrEqual(1);
    expect(r.notes).toMatch(/dlq_meta rows 5 \(one per poison record\)/);
  },
  // Replay: produced (acked) but the dlq_meta row not marked: the re-run replays that one record again (one extra
  // record in the source topic), stored as a copy that FINAL hides and the merge removes; every dead letter is marked once.
  'replay:after-produce-before-mark': (r) => {
    expect(r.duplicatesProduced).toBe(1);
    expect(r.duplicatesProcessed).toBeLessThanOrEqual(1);
    expect(r.committedAtCrash).toBe(REPLAY_CRASH_MARKED);
  },
  // Outbox relay (S3-F4). Claimed + locked, nothing produced: published once after the restart; the claimed batch
  // keeps attempts 2 (an attempt that never reached Kafka).
  'relay:before-publish': (r) => {
    expect(r.duplicatesProduced).toBe(0);
    expect(r.notes).toMatch(/max attempts 2/);
  },
  // Acked, not marked: the batch is published again; the consumer applies each change once.
  'relay:after-publish-before-mark': (r) => {
    expect(r.duplicatesProduced).toBe(50);
    expect(r.duplicatesProcessed).toBe(50);
  },
  // Marked but not committed: the mark dies with the connection, same as above.
  'relay:after-mark-before-commit': (r) => {
    expect(r.duplicatesProduced).toBe(50);
    expect(r.duplicatesProcessed).toBe(50);
  },
  // admin-api killed with the change + outbox row uncommitted: nothing of it anywhere, the next change gets the
  // next version (no gap), every committed change published once.
  'admin:after-update-before-commit': (r) => {
    expect(r.duplicatesProduced).toBe(0);
    expect(r.storedAtCrash).toBe(5);
    expect(r.committedAtCrash).toBe(5);
    expect(r.notes).toMatch(/0 published; next PUT got version 6; versions on the topic 1,2,3,4,5,6$/);
  },
  // Stage 4 raw sink (ClickHouse). Nothing of the crashed batch was inserted: the restart inserts it once.
  'raw-sink:after-fetch': (r) => expect(r.notes).toMatch(/copies before a merge: 0$/),
  'raw-sink:before-insert': (r) => expect(r.notes).toMatch(/copies before a merge: 0$/),
  // Inserted, offset not committed: the re-read backlog is cut into the same 500-row batch, so its re-insert
  // carries the same token and ClickHouse drops it (a counted dedup hit): no copy even before a merge.
  'raw-sink:after-insert-before-commit': (r) => {
    expect(r.notes).toMatch(/dropped by their dedup token: [1-9]/);
    expect(r.notes).toMatch(/copies before a merge: 0$/);
  },
  'raw-sink:after-commit': (r) => expect(r.notes).toMatch(/copies before a merge: 0$/),
  // Stage 4 agg sink (Path B). Replace, not add: whatever was re-inserted, every key ends at its highest version.
  'agg-sink:after-insert-before-commit': (r) => expect(r.notes).toMatch(/all at the highest version$/),
  'agg-sink:after-commit': (r) => expect(r.notes).toMatch(/all at the highest version$/),
  // Stage 4 processor (checkpoints). Path B equals the reference after every crash; records published after the
  // last checkpoint are published again with the same key and version (replaced by the agg sink).
  'processor:after-emit-before-checkpoint': (r) => expect(r.duplicatesProduced).toBeGreaterThan(0),
  'processor:during-checkpoint': (r) => expect(r.notes).toMatch(/^restored checkpoint/),
  'processor:after-checkpoint-before-emit': (r) => expect(r.notes).toMatch(/^restored checkpoint/),
  // Key done: the retry gets the original result (replayed 202), nothing new is produced.
  'api:after-complete-before-response': (r) => {
    expect(r.duplicatesProduced).toBe(0);
    expect(r.notes).toMatch(/1x replayed/);
  },
};

describe('crash matrix', () => {
  const store = new StoreProbe();
  const results: CrashResult[] = [];

  afterAll(async () => {
    await store.end();
    if (only.length > 0 || results.length !== CRASH_POINTS.length) return; // partial run: keep the last full table
    let commit = 'unknown';
    try {
      commit = execFileSync('git', ['rev-parse', '--short', 'HEAD'], { encoding: 'utf8' }).trim();
      if (execFileSync('git', ['status', '--porcelain'], { encoding: 'utf8' }).trim()) commit += '+dirty';
    } catch {
      /* not a git checkout */
    }
    // pointsHash: tools/guarantee-check fails when points.ts changed after this matrix was generated (stale).
    const pointsHash = createHash('sha256').update(readFileSync(resolve(import.meta.dirname, '../../../packages/fault-injector/src/points.ts'))).digest('hex');
    const matrix = { generatedAt: new Date().toISOString(), commit, pointsHash, results };
    mkdirSync(OUT, { recursive: true });
    writeFileSync(resolve(OUT, 'crash-matrix.json'), `${JSON.stringify(matrix, null, 2)}\n`);
    writeFileSync(resolve(OUT, 'crash-matrix.md'), renderMarkdown(matrix));
  });

  it.each(points.map((p) => [p.name, p] as const))('[G2.crash-matrix] %s', async (_name, point) => {
    const scenario = SCENARIOS[point.component];
    expect(scenario, `no scenario for component ${point.component}`).toBeDefined();
    const r = await scenario(point, store);
    results.push(r);
    console.info(`[crash-matrix] ${JSON.stringify(r)}`);
    expect(r.crashed).toBe(true);
    expect(r.lost).toBe(0);
    expect(r.duplicatesStored).toBe(0);
    if (point.component === 'admin' || point.component === 'raw-sink' || point.component === 'agg-sink') expect(r.duplicatesProduced).toBe(0); // they never touch the log
    // dlq / replay rows: duplicatesProduced counts dead letters published twice (dlq) or records re-injected twice (replay)
    EXPECT[point.name]?.(r);
  });
});
