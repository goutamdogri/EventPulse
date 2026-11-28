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

export type Args = BackfillArgs | { cmd: 'help' };

export const USAGE = `processor-reset (S4-F6): reprocess a range of Path B.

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
  if (cmd !== 'backfill') throw new UsageError(`unknown command: ${cmd} (step 7 adds "reset" for checkpoints)`);
  const flags = new Map<string, string>();
  const bools = new Set<string>();
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (!a.startsWith('--')) throw new UsageError(`unexpected argument: ${a}`);
    const name = a.slice(2);
    if (name === 'force' || name === 'dry-run') {
      bools.add(name);
      continue;
    }
    const v = rest[i + 1];
    if (v === undefined || v.startsWith('--')) throw new UsageError(`--${name} needs a value`);
    flags.set(name, v);
    i++;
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
      DEBUG_FLUSH: 'true',
      DEBUG_STATE: 'false',
      METRICS_PORT: String(a.port),
    },
  };
}
