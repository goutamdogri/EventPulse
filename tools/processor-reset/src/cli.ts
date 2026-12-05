// processor-reset (S4-F5, S4-F6). See plan.ts for the commands and the backfill procedure.
//   make processor-checkpoints               inspect
//   make processor-reset [ARGS=--force]      delete the checkpoints (the processor must be stopped)
//   make processor-backfill FROM=2026-11-28T10:00 TO=2026-11-28T11:00

import { spawn } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseEnv } from 'node:util';
import { createKafka, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { createPool } from '@eventpulse/pg';
import { USAGE, UsageError, parseArgs, planBackfill, settingsFromEnv } from './plan.ts';
import type { Args, BackfillArgs, CheckpointArgs } from './plan.ts';

const PROCESSOR_DIR = resolve(import.meta.dirname, '../../../services/processor');
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** The processor's env file (default services/processor/.env) under the caller's environment (which wins). */
function processorEnv(envFile: string | undefined): { env: Record<string, string | undefined>; fileEnv: Record<string, string> } {
  const file = envFile === 'none' ? undefined : resolve(envFile ?? resolve(PROCESSOR_DIR, '.env'));
  const fileEnv = file && existsSync(file) ? (parseEnv(readFileSync(file, 'utf8')) as Record<string, string>) : {};
  return { env: { ...fileEnv, ...process.env }, fileEnv };
}

async function backfill(a: BackfillArgs): Promise<number> {
  const { env, fileEnv } = processorEnv(a.envFile);
  const plan = planBackfill(a, settingsFromEnv(env), Date.now());
  const iso = (ms: number) => new Date(ms).toISOString();
  console.log(`[backfill] windows starting in [${iso(a.from)}, ${iso(a.to)}): group ${plan.groupId}, start at records from ${iso(plan.startAt)}, done at watermark ${iso(plan.exitAfter)}`);
  if (a.dryRun) {
    console.log(JSON.stringify(plan.env, null, 2));
    return 0;
  }
  if (!existsSync(resolve(PROCESSOR_DIR, 'dist/main.js'))) throw new Error('services/processor is not built (pnpm --filter @eventpulse/processor build)');

  const proc = spawn(process.execPath, ['dist/main.js'], { cwd: PROCESSOR_DIR, env: { ...fileEnv, ...process.env, ...plan.env }, stdio: ['ignore', 'inherit', 'inherit'] });
  const exited = new Promise<number | null>((r) => proc.once('exit', (code) => r(code)));
  let code: number | null | undefined;
  void exited.then((c) => (code = c));
  const base = `http://localhost:${a.port}`;
  const deadline = Date.now() + a.timeoutMs;
  let quietSince: number | undefined;
  let flushed = false;
  try {
    while (code === undefined) {
      if (Date.now() > deadline) {
        console.error(`[backfill] timed out after ${a.timeoutMs} ms: stopping the backfill processor`);
        proc.kill('SIGTERM');
        await exited;
        return 1;
      }
      await sleep(1_000);
      if (code !== undefined || flushed) continue;
      let st: any;
      try {
        st = await (await fetch(`${base}/debug/stats`)).json();
      } catch {
        continue; // starting
      }
      const parts = Object.values(st.watermark?.partitions ?? {}) as { caughtUp: boolean }[];
      const caughtUp = parts.length > 0 && parts.every((p) => p.caughtUp);
      if (!caughtUp) {
        quietSince = undefined;
        continue;
      }
      quietSince ??= Date.now();
      // Caught up, but no live traffic moves the watermark past the range: finish with a flush to the exit watermark
      // (safe: the range is settled, its windows end before it).
      if (Date.now() - quietSince >= a.quietMs) {
        console.log(`[backfill] caught up and quiet for ${a.quietMs} ms (watermark ${st.watermark.globalIso}): flushing to ${iso(plan.exitAfter)}`);
        const r = await fetch(`${base}/debug/flush?watermark=${plan.exitAfter}`, { method: 'POST' });
        if (r.status !== 200) throw new Error(`flush failed: ${r.status} ${await r.text()}`);
        flushed = true;
      }
    }
  } finally {
    if (code === undefined && proc.exitCode === null) proc.kill('SIGTERM');
    await exited;
    await deleteGroup(env, plan.groupId);
  }
  if (code !== 0) {
    console.error(`[backfill] the backfill processor exited with code ${code}`);
    return 1;
  }
  console.log(`[backfill] done. Check it: make agg-compare-all TENANT=<t> FROM=${iso(a.from)} TO=${iso(a.to)}`);
  return 0;
}

/** inspect / reset of the checkpoint rows (db/migrations/0009_processor_checkpoint.sql). */
async function checkpoints(a: CheckpointArgs): Promise<number> {
  const { env } = processorEnv(a.envFile);
  if (!env.DATABASE_URL) throw new UsageError('DATABASE_URL is not set (services/processor/.env)');
  const id = a.processorId || env.PROCESSOR_ID || 'processor-1';
  const pool = createPool({ url: env.DATABASE_URL, name: 'processor-reset', max: 1 }); // S6-F5 lint: pools only from packages/pg
  try {
    const rows = (
      await pool.query(
        `SELECT c.partition, c.checkpoint_id, c.kafka_offset, c.watermark_ms, c.idle, c.owner, extract(epoch FROM now() - c.updated_at) * 1000 AS age_ms, s.size_bytes, s.checkpoint_id AS state_id
           FROM processor_checkpoint c LEFT JOIN processor_state s USING (processor_id, partition) WHERE c.processor_id = $1 ORDER BY c.partition`,
        [id],
      )
    ).rows.map((r) => ({
      partition: r.partition,
      checkpointId: Number(r.checkpoint_id),
      offset: String(r.kafka_offset),
      watermark: r.watermark_ms === null ? null : new Date(Number(r.watermark_ms)).toISOString(),
      idle: r.idle,
      owner: r.owner,
      ageMs: Math.round(Number(r.age_ms)),
      sizeBytes: r.size_bytes,
      consistent: r.state_id !== null && String(r.state_id) === String(r.checkpoint_id),
    }));
    if (a.cmd === 'inspect') {
      if (a.json) console.log(JSON.stringify({ processorId: id, partitions: rows }, null, 2));
      else if (rows.length === 0) console.log(`[checkpoints] ${id}: none (the next start begins at PROCESSOR_START)`);
      else {
        console.log(`[checkpoints] ${id}:`);
        for (const r of rows) console.log(`  p${r.partition}  id ${r.checkpointId}  offset ${r.offset}  watermark ${r.watermark ?? '-'}${r.idle ? ' (idle)' : ''}  ${r.sizeBytes ?? '?'} B  ${Math.round(r.ageMs / 1000)} s ago  by ${r.owner}${r.consistent ? '' : '  INCONSISTENT (state row id differs)'}`);
      }
      return rows.every((r) => r.consistent) ? 0 : 1;
    }
    const recent = rows.filter((r) => r.ageMs < a.recentMs);
    if (recent.length > 0 && !a.force) {
      console.error(`[reset] ${id}: refused: partition(s) ${recent.map((r) => r.partition).join(',')} checkpointed less than ${a.recentMs} ms ago (by ${[...new Set(recent.map((r) => r.owner))].join(', ')}). Stop the processor first, or pass --force.`);
      return 1;
    }
    const c = await pool.connect();
    try {
      await c.query('BEGIN');
      await c.query('DELETE FROM processor_state WHERE processor_id = $1', [id]);
      const n = (await c.query('DELETE FROM processor_checkpoint WHERE processor_id = $1', [id])).rowCount ?? 0;
      await c.query('COMMIT');
      console.log(`[reset] ${id}: deleted ${n} checkpoint(s). The next start rebuilds every partition from PROCESSOR_START (the Path B output replaces itself).`);
    } catch (e) {
      await c.query('ROLLBACK').catch(() => undefined);
      throw e;
    } finally {
      c.release();
    }
    return 0;
  } finally {
    await pool.end();
  }
}

/** The temporary group is of no use afterwards (its offsets are for lag only). */
async function deleteGroup(env: Record<string, string | undefined>, groupId: string) {
  const admin = createKafka(loadKafkaClientConfig(env, 'processor-reset')).admin();
  try {
    await admin.connect();
    await admin.deleteGroups([groupId]);
    console.log(`[backfill] deleted consumer group ${groupId}`);
  } catch (e) {
    console.warn(`[backfill] could not delete consumer group ${groupId}: ${(e as Error).message}`);
  } finally {
    await admin.disconnect().catch(() => undefined);
  }
}

async function main(): Promise<number> {
  let args: Args;
  try {
    args = parseArgs(process.argv.slice(2));
  } catch (e) {
    if (e instanceof UsageError) {
      console.error(`${e.message}\n\n${USAGE}`);
      return 64;
    }
    throw e;
  }
  if (args.cmd === 'help') {
    console.log(USAGE);
    return 0;
  }
  try {
    return args.cmd === 'backfill' ? await backfill(args) : await checkpoints(args);
  } catch (e) {
    if (e instanceof UsageError) {
      console.error(`[backfill] ${e.message}`);
      return 64;
    }
    throw e;
  }
}

main().then(
  (code) => process.exit(code),
  (e) => {
    console.error(`[backfill] FAILED: ${(e as Error).stack}`);
    process.exit(1);
  },
);
