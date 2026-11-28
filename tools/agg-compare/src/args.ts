// Argument parsing of agg-compare (pure, unit-tested).

import { PATH_B_FORMS, SOURCES } from '@eventpulse/agg-queries';
import type { AggSource, PathBForm } from '@eventpulse/agg-queries';

export class UsageError extends Error {
  readonly name = 'UsageError';
}

export interface CompareArgs {
  cmd: 'compare' | 'compare-all';
  tenant: string;
  /** compare: one spec; compare-all: every spec in `windows`. */
  window: string;
  windows: string[];
  pathBForm: PathBForm;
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

export const ALL_WINDOWS = ['1m', '1h', '5m_s1m'];

export const USAGE = `agg-compare (S4-F7, S4-F6): compare two aggregate sources window by window.

  agg-compare compare --tenant T --from ISO --to ISO [--window 1m|1h|5m] [--left reference] [--right path-a]
                      [--types a,b] [--tolerance 1e-9] [--limit 50] [--form final|argmax] [--json]
      Windows whose START is in [from, to). Sources: ${SOURCES.join(', ')}.
      --tolerance: relative, for sum / min / max (0 = exact). cnt and value_cnt are always exact.
      --form: how path-b collapses versions (FINAL, default, or argMax(col, version)); same result.
  agg-compare compare-all --tenant T --from ISO --to ISO [--windows 1m,1h,5m_s1m] [--left reference] [--right path-b] ...
      compare for every window spec; exit 1 if any differs.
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
  if (cmd !== 'compare' && cmd !== 'compare-all') throw new UsageError(`unknown command: ${cmd}`);

  const known = new Set(['tenant', 'window', 'windows', 'from', 'to', 'left', 'right', 'types', 'tolerance', 'limit', 'form']);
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
  const right = source('right', cmd === 'compare-all' ? 'path-b' : 'path-a');
  if (left === right) throw new UsageError('--left and --right are the same source');
  const form = flags.get('form') ?? 'final';
  if (!(PATH_B_FORMS as readonly string[]).includes(form)) throw new UsageError(`--form: ${PATH_B_FORMS.join(' | ')}`);
  if (cmd === 'compare' && flags.has('windows')) throw new UsageError('--windows is for compare-all (compare takes --window)');
  if (cmd === 'compare-all' && flags.has('window')) throw new UsageError('--window is for compare (compare-all takes --windows)');
  const windows = (flags.get('windows') ?? ALL_WINDOWS.join(',')).split(',').map((s) => s.trim()).filter(Boolean);
  if (windows.length === 0) throw new UsageError('--windows: none');
  return {
    cmd,
    tenant,
    window: flags.get('window') ?? '1m',
    windows,
    pathBForm: form as PathBForm,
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
