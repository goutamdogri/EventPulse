// processor-reset: argument parsing and the backfill plan (pure, unit-tested).
//
// A backfill re-runs the processor over a range of event time with a TEMPORARY instance in its own consumer group,
// next to the live processor (which is not touched). It starts every partition at the records produced from
// FROM - margin (margin = largest window + allowed lateness + out-of-orderness: the watermark and the windows that
// straddle FROM are rebuilt first), publishes only windows whose start is in [FROM, TO), and exits once its watermark
// passed TO + largest window + lateness. The records have the same keys and versions as the live ones, and the agg
// sink REPLACES by version: the result is identical, never doubled (docs/runbooks/backfill.md).

export class UsageError extends Error {
  readonly name = 'UsageError';
}

export interface BackfillArgs {
  cmd: 'backfill';
  from: number;
  to: number;
  /** Extra margin before FROM (ms), on top of the processor horizon. */
  marginMs: number;
  /** Allow a range that is not settled yet (its windows may still change). */
  force: boolean;
  dryRun: boolean;
  /** Finish by a flush to the exit watermark if the stream goes quiet (all partitions caught up) for this long. */
  quietMs: number;
  timeoutMs: number;
  port: number;
  /** The processor env file (default services/processor/.env); 'none' = only the caller's environment. */
  envFile?: string;
}

/** S4-F5: list or delete the checkpoints of one processor id. */
export interface CheckpointArgs {
  cmd: 'inspect' | 'reset';
  /** Default: PROCESSOR_ID of the processor env (processor-1). */
  processorId?: string;
  /** reset: even if a checkpoint was written in the last `recentMs` (the processor may still be running). */
  force: boolean;
  recentMs: number;
  envFile?: string;
  json: boolean;
}

export type Args = BackfillArgs | CheckpointArgs | { cmd: 'help' };

export const USAGE = `processor-reset (S4-F5, S4-F6): the processor's checkpoints, and reprocessing Path B.

  processor-reset inspect [--processor-id processor-1] [--json]
      Checkpoint rows per partition: checkpoint id, offset, watermark, idle, owner, age, state size.
  processor-reset reset [--processor-id processor-1] [--recent-ms 15000] [--force]
      Delete every checkpoint of the processor id: its next start rebuilds each partition from PROCESSOR_START
      (a full reprocess; the output replaces itself). STOP THE PROCESSOR FIRST: a checkpoint written in the last
      --recent-ms means it may still run (refused unless --force).

  processor-reset backfill --from ISO --to ISO [--margin-ms 0] [--quiet-ms 15000] [--timeout-ms 1800000]
                           [--port 8049] [--processor-env services/processor/.env|none] [--force] [--dry-run]
      Runs a temporary processor (group processor-backfill-<from>-<to>-<ts>) over the windows starting in [from, to)
      while the live processor keeps running; exits when they are all final and published. Same keys and versions as
      the live output, and the agg sink replaces by version: no double counting.
      --force: allow a range whose windows may still change (to + largest window + lateness is in the future).

Reads the processor's env (services/processor/.env) for Kafka, the registry, windows and lateness.
Never use this (or re-insert into events_raw) to "backfill" Path A: its views ADD, so re-inserted rows double count.
Exit: 0 done, 1 failed or timed out, 64 usage.`;

export function parseTime(name: string, v: string | undefined): number {
  if (!v) throw new UsageError(`--${name} is required`);
  const s = /[zZ]|[+-]\d{2}:?\d{2}$/.test(v) || /^\d{4}-\d{2}-\d{2}$/.test(v) ? v : `${v}Z`;
  const ms = Date.parse(s);
  if (!Number.isFinite(ms)) throw new UsageError(`--${name}: not a date-time: ${v}`);
  return ms;
}

const int = (name: string, v: string | undefined, def: number, min = 0) => {
  if (v === undefined) return def;
  const n = Number(v);
  if (!Number.isInteger(n) || n < min) throw new UsageError(`--${name} must be an integer >= ${min}`);
  return n;
};

export function parseArgs(argv: string[]): Args {
  const [cmd = 'help', ...rest] = argv;
  if (cmd === 'help' || cmd === '--help' || cmd === '-h') return { cmd: 'help' };
  if (cmd !== 'backfill' && cmd !== 'inspect' && cmd !== 'reset') throw new UsageError(`unknown command: ${cmd}`);
  const flags = new Map<string, string>();
  const bools = new Set<string>();
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (!a.startsWith('--')) throw new UsageError(`unexpected argument: ${a}`);
    const name = a.slice(2);
    if (name === 'force' || name === 'dry-run' || name === 'json') {
      bools.add(name);
      continue;
    }
    const v = rest[i + 1];
    if (v === undefined || v.startsWith('--')) throw new UsageError(`--${name} needs a value`);
    flags.set(name, v);
    i++;
  }
  if (cmd === 'inspect' || cmd === 'reset') {
    for (const k of flags.keys()) if (!['processor-id', 'recent-ms', 'processor-env'].includes(k)) throw new UsageError(`unknown flag: --${k}`);
    const id = flags.get('processor-id');
    if (id !== undefined && !/^[A-Za-z0-9_.-]{1,64}$/.test(id)) throw new UsageError('--processor-id: letters, digits, . _ - only (1-64)');
    return {
      cmd,
      ...(id !== undefined ? { processorId: id } : {}),
      force: bools.has('force'),
      recentMs: int('recent-ms', flags.get('recent-ms'), 15_000),
      ...(flags.has('processor-env') ? { envFile: flags.get('processor-env')! } : {}),
      json: bools.has('json'),
    };
  }
  const known = new Set(['from', 'to', 'margin-ms', 'quiet-ms', 'timeout-ms', 'port', 'processor-env']);
  for (const k of flags.keys()) if (!known.has(k)) throw new UsageError(`unknown flag: --${k}`);
  const from = parseTime('from', flags.get('from'));
  const to = parseTime('to', flags.get('to'));
  if (from >= to) throw new UsageError('--from must be before --to');
  return {
    cmd: 'backfill',
    from,
    to,
    marginMs: int('margin-ms', flags.get('margin-ms'), 0),
    quietMs: int('quiet-ms', flags.get('quiet-ms'), 15_000, 1),
    timeoutMs: int('timeout-ms', flags.get('timeout-ms'), 30 * 60_000, 1),
    port: int('port', flags.get('port'), 8049, 1),
    ...(flags.has('processor-env') ? { envFile: flags.get('processor-env')! } : {}),
    force: bools.has('force'),
    dryRun: bools.has('dry-run'),
  };
}

export interface ProcessorSettings {
  /** Largest window size (ms). */
  maxWindowMs: number;
  allowedLatenessMs: number;
  outOfOrdernessMs: number;
}

export interface BackfillPlan {
  groupId: string;
  processorId: string;
  startAt: number;
  exitAfter: number;
  env: Record<string, string>;
}

/** Window sizes of PROCESSOR_WINDOWS ("name:sizeMs:slideMs,..."), or the default specs (largest 1 h). */
export function settingsFromEnv(env: Record<string, string | undefined>): ProcessorSettings {
  const specs = (env.PROCESSOR_WINDOWS || '1m:60000:60000,1h:3600000:3600000,5m_s1m:300000:60000').split(',').map((s) => Number(s.split(':')[1]));
  if (specs.some((n) => !Number.isFinite(n) || n <= 0)) throw new UsageError(`PROCESSOR_WINDOWS: cannot read the window sizes of "${env.PROCESSOR_WINDOWS}"`);
  const n = (k: string, d: number) => (env[k] ? Number(env[k]) : d);
  return { maxWindowMs: Math.max(...specs), allowedLatenessMs: n('ALLOWED_LATENESS_MS', 120_000), outOfOrdernessMs: n('OUT_OF_ORDERNESS_MS', 10_000) };
}

const stamp = (ms: number) => new Date(ms).toISOString().replace(/[-:]/g, '').replace(/\.\d{3}Z$/, 'Z');

export function planBackfill(a: BackfillArgs, s: ProcessorSettings, now: number): BackfillPlan {
  const horizon = s.maxWindowMs + s.allowedLatenessMs;
  const exitAfter = a.to + horizon;
  if (!a.force && exitAfter + s.outOfOrdernessMs > now) {
    throw new UsageError(
      `the range is not settled: windows up to ${new Date(a.to).toISOString()} can still change until the watermark passes ${new Date(exitAfter).toISOString()} (largest window + lateness). Wait, or pass --force.`,
    );
  }
  const startAt = a.from - horizon - s.outOfOrdernessMs - a.marginMs;
  const id = `backfill-${stamp(a.from)}-${stamp(a.to)}-${now}`;
  return {
    groupId: `processor-${id}`,
    processorId: id,
    startAt,
    exitAfter,
    env: {
      CONSUMER_GROUP_ID: `processor-${id}`,
      PROCESSOR_ID: id,
      PROCESSOR_START: 'timestamp',
      PROCESSOR_START_AT: String(startAt),
      BACKFILL_FROM: new Date(a.from).toISOString(),
      BACKFILL_TO: new Date(a.to).toISOString(),
      BACKFILL_EXIT_AFTER: new Date(exitAfter).toISOString(),
      // Only finals and late updates: the highest versions; open windows' early records are not needed.
      EARLY_EMIT: 'false',
      // A temporary instance: never checkpoints (it would leave rows under its id), state in memory only.
      CHECKPOINT_ENABLED: 'false',
      DEBUG_FLUSH: 'true',
      DEBUG_STATE: 'false',
      METRICS_PORT: String(a.port),
    },
  };
}
