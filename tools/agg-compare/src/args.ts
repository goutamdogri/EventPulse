// Argument parsing of agg-compare (pure, unit-tested).

import { SOURCES } from '@eventpulse/agg-queries';
import type { AggSource } from '@eventpulse/agg-queries';

export class UsageError extends Error {
  readonly name = 'UsageError';
}

export interface CompareArgs {
  cmd: 'compare';
  tenant: string;
  window: string;
  from: Date;
  to: Date;
  left: AggSource;
  right: AggSource;
  types: string[];
  tolerance: number;
  limit: number;
  json: boolean;
}

export interface BackfillArgs {
  cmd: 'backfill-path-a';
  force: boolean;
}

export type Args = CompareArgs | BackfillArgs | { cmd: 'help' };

export const USAGE = `agg-compare (S4-F7): compare two aggregate sources window by window.

  agg-compare compare --tenant T --from ISO --to ISO [--window 1m|1h|5m] [--left reference] [--right path-a]
                      [--types a,b] [--tolerance 1e-9] [--limit 50] [--json]
      Windows whose START is in [from, to). Sources: ${SOURCES.join(', ')} (path-b: not available until S4-F6).
      --tolerance: relative, for sum / min / max (0 = exact). cnt and value_cnt are always exact.
  agg-compare backfill-path-a [--force]
      One-off: copy events_raw rows inserted before the Path A views existed into their targets (refuses twice).

Env: CLICKHOUSE_URL, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, CLICKHOUSE_DB (eventpulse).
Exit: 0 equal / done, 1 different, 2 ClickHouse or source error, 64 usage.`;

function parseTime(name: string, v: string | undefined): Date {
  if (!v) throw new UsageError(`--${name} is required`);
  // Without a zone, a time is UTC (never local time).
  const s = /[zZ]|[+-]\d{2}:?\d{2}$/.test(v) || /^\d{4}-\d{2}-\d{2}$/.test(v) ? v : `${v}Z`;
  const d = new Date(s);
  if (!Number.isFinite(d.getTime())) throw new UsageError(`--${name}: not a date-time: ${v}`);
  return d;
}

export function parseArgs(argv: string[]): Args {
  const [cmd = 'help', ...rest] = argv;
  if (cmd === 'help' || cmd === '--help' || cmd === '-h') return { cmd: 'help' };
  const flags = new Map<string, string>();
  const bools = new Set<string>();
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (!a.startsWith('--')) throw new UsageError(`unexpected argument: ${a}`);
    const name = a.slice(2);
    if (name === 'json' || name === 'force') {
      bools.add(name);
      continue;
    }
    const v = rest[i + 1];
    if (v === undefined || v.startsWith('--')) throw new UsageError(`--${name} needs a value`);
    flags.set(name, v);
    i++;
  }
  if (cmd === 'backfill-path-a') return { cmd, force: bools.has('force') };
  if (cmd !== 'compare') throw new UsageError(`unknown command: ${cmd}`);

  const known = new Set(['tenant', 'window', 'from', 'to', 'left', 'right', 'types', 'tolerance', 'limit']);
  for (const k of flags.keys()) if (!known.has(k)) throw new UsageError(`unknown flag: --${k}`);
  const tenant = flags.get('tenant');
  if (!tenant) throw new UsageError('--tenant is required');
  const source = (name: string, def: AggSource): AggSource => {
    const v = flags.get(name) ?? def;
    if (!(SOURCES as readonly string[]).includes(v)) throw new UsageError(`--${name}: unknown source "${v}" (${SOURCES.join(', ')})`);
    return v as AggSource;
  };
  const from = parseTime('from', flags.get('from'));
  const to = parseTime('to', flags.get('to'));
  if (from.getTime() >= to.getTime()) throw new UsageError('--from must be before --to');
  const tolerance = Number(flags.get('tolerance') ?? '1e-9');
  if (!Number.isFinite(tolerance) || tolerance < 0) throw new UsageError('--tolerance must be a number >= 0');
  const limit = Number(flags.get('limit') ?? '50');
  if (!Number.isInteger(limit) || limit < 1) throw new UsageError('--limit must be an integer >= 1');
  const left = source('left', 'reference');
  const right = source('right', 'path-a');
  if (left === right) throw new UsageError('--left and --right are the same source');
  return {
    cmd: 'compare',
    tenant,
    window: flags.get('window') ?? '1m',
    from,
    to,
    left,
    right,
    types: (flags.get('types') ?? '').split(',').map((s) => s.trim()).filter(Boolean),
    tolerance,
    limit,
    json: bools.has('json'),
  };
}
