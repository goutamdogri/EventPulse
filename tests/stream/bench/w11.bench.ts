// W11 "Time pitfalls": the measurement harness. Started by loadtests/k6/stage-4/W11/run.sh through
// vitest.config.w11.ts (vitest only because it resolves the suite's helpers; nothing here is a pass/fail test).
//
// A correctness experiment, not a load test. Every run:
//   1. ingest   the API's own parser (services/ingest-api/src/events/event-time.ts normalizeOccurredAt) on a table of
//               occurred_at strings: zones, offsets, no zone, impossible dates, DST wall times -> ingest.tsv
//   2. events   two event sets, every occurred_at written the way a client in some zone would send it (local wall
//               clock + its offset), normalized by the same parser, produced through a fresh Stage 4 pipeline:
//               - boundary: around 9 boundaries (UTC midnight, local midnights in +05:30 / +05:45, month end, year
//                 end, the EU and US DST switches), instants at -30 min, -1 ms, 0, +1 ms, +30 min, each written in 7
//                 zones (Z, +05:30, +05:45, -08:00, +14:00, -12:00, and the boundary's own local zone)
//               - sweep: one event every 10 min for 56 h around 6 local days (Berlin and New York DST days, India
//                 and Nepal), written with that zone's real offset at the instant
//              the type of every event is its case name, so every case has its own windows.
//   3. windows  the expected window counts, computed here from the epoch ms with integer arithmetic, vs Path B and
//               Path A rows (1m, 1h, 5m_s1m); and reference vs Path A / Path B per window (the suite's diffs())
//   4. pitfalls - naive parsing: the same strings read WITHOUT their offset (wall clock taken as UTC): how many
//                 events land in another 1m / 1h window or UTC day -> naive.tsv
//               - local daily rollups: per sweep, the events of the local day (from the epoch ms and the zone, via
//                 Intl) vs the sum of Path B's 1h windows that start in that local day; how many events a 1h-window
//                 rollup puts in the wrong local day; the same local day computed by ClickHouse (toDate(t, tz)), the
//                 number of UTC hours in the local day (23 / 24 / 25) and local hour labels that cover two UTC
//                 hours (the repeated hour of a fall-back) -> localday.tsv
// Per run one row in summary.tsv, its time window in runs.tsv.
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fetchAggregates } from '@eventpulse/agg-queries';
import { normalizeOccurredAt } from '../../../services/ingest-api/src/events/event-time.js';
import { mulberry32, seededUuid } from '../src/fixtures.js';
import { WINDOWS, pipeline } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import type { GoldenEvent } from '../src/golden.js';
import { produceGolden, sleep } from '../src/processes.js';

const env = process.env;
const num = (k: string, d: number) => (env[k] === undefined || env[k] === '' ? d : Number(env[k]));
const OUT = env.W11_OUT ?? '';
const REPS = num('REPS', 3);
const METRICS_PORT = env.METRICS_PORT || '8042';
const RANGE = { from: '2026-03-01T00:00:00Z', to: '2027-01-03T00:00:00Z' };

const MIN = 60_000;
const HOUR = 3_600_000;
const DAY = 86_400_000;

// ---- time helpers (Intl: Node's ICU time zone database) ----------------------------------------------------------

const fmtCache = new Map<string, Intl.DateTimeFormat>();
function parts(ms: number, tz: string) {
  let f = fmtCache.get(tz);
  if (!f) {
    f = new Intl.DateTimeFormat('en-CA', { timeZone: tz, hourCycle: 'h23', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit' });
    fmtCache.set(tz, f);
  }
  const o = Object.fromEntries(f.formatToParts(new Date(ms)).map((p) => [p.type, p.value]));
  return { y: +o.year, mo: +o.month, d: +o.day, h: +o.hour, mi: +o.minute, s: +o.second };
}
/** The zone's UTC offset at an instant, in minutes. */
function offsetMin(ms: number, tz: string): number {
  if (tz === 'UTC') return 0;
  const p = parts(ms, tz);
  return Math.round((Date.UTC(p.y, p.mo - 1, p.d, p.h, p.mi, p.s) - Math.floor(ms / 1000) * 1000) / MIN);
}
const localDate = (ms: number, tz: string) => {
  const p = parts(ms, tz);
  return `${p.y}-${String(p.mo).padStart(2, '0')}-${String(p.d).padStart(2, '0')}`;
};
const zoneStr = (off: number) => (off === 0 ? 'Z' : `${off > 0 ? '+' : '-'}${String(Math.floor(Math.abs(off) / 60)).padStart(2, '0')}:${String(Math.abs(off) % 60).padStart(2, '0')}`);
/** The instant written as a client in a zone with this offset would: local wall clock + offset. */
const asLocal = (ms: number, off: number) => `${new Date(ms + off * MIN).toISOString().slice(0, 23)}${zoneStr(off)}`;
const floorTo = (ms: number, size: number) => Math.floor(ms / size) * size;

// ---- the event sets ------------------------------------------------------------------------------------------------

const CASES = [
  { name: 'utc_midnight', at: '2026-11-28T00:00:00Z', tz: 'Europe/Berlin' },
  { name: 'ist_midnight', at: '2026-11-27T18:30:00Z', tz: 'Asia/Kolkata' }, // 00:00 +05:30
  { name: 'npt_midnight', at: '2026-11-27T18:15:00Z', tz: 'Asia/Kathmandu' }, // 00:00 +05:45
  { name: 'month_end', at: '2026-12-01T00:00:00Z', tz: 'America/New_York' },
  { name: 'year_end', at: '2027-01-01T00:00:00Z', tz: 'Pacific/Kiritimati' }, // +14:00: already 14:00 on Jan 1 there
  { name: 'eu_dst_spring', at: '2026-03-29T01:00:00Z', tz: 'Europe/Berlin' }, // 02:00 CET -> 03:00 CEST
  { name: 'eu_dst_fall', at: '2026-10-25T01:00:00Z', tz: 'Europe/Berlin' }, // 03:00 CEST -> 02:00 CET
  { name: 'us_dst_spring', at: '2026-03-08T07:00:00Z', tz: 'America/New_York' }, // 02:00 EST -> 03:00 EDT
  { name: 'us_dst_fall', at: '2026-11-01T06:00:00Z', tz: 'America/New_York' }, // 02:00 EDT -> 01:00 EST
];
const DELTAS = [-30 * MIN, -1, 0, 1, 30 * MIN];
const FIXED_OFFSETS = [0, 330, 345, -480, 840, -720];
const SWEEPS = [
  { name: 'sweep_berlin_spring', tz: 'Europe/Berlin', day: '2026-03-29' },
  { name: 'sweep_berlin_fall', tz: 'Europe/Berlin', day: '2026-10-25' },
  { name: 'sweep_ny_spring', tz: 'America/New_York', day: '2026-03-08' },
  { name: 'sweep_ny_fall', tz: 'America/New_York', day: '2026-11-01' },
  { name: 'sweep_india', tz: 'Asia/Kolkata', day: '2026-11-27' },
  { name: 'sweep_nepal', tz: 'Asia/Kathmandu', day: '2026-11-27' },
];
const SWEEP_STEP = 10 * MIN;

interface Ev {
  type: string;
  raw: string; // what the client sent
  ms: number; // the instant (normalized)
}
function buildEvents(): Ev[] {
  const out: Ev[] = [];
  for (const c of CASES) {
    const b = Date.parse(c.at);
    for (const d of DELTAS) {
      const ms = b + d;
      for (const off of [...FIXED_OFFSETS, offsetMin(ms, c.tz)]) out.push({ type: c.name, raw: asLocal(ms, off), ms });
    }
  }
  for (const s of SWEEPS) {
    const d0 = Date.parse(`${s.day}T00:00:00Z`);
    for (let ms = d0 - 16 * HOUR; ms < d0 + DAY + 16 * HOUR; ms += SWEEP_STEP) out.push({ type: s.name, raw: asLocal(ms, offsetMin(ms, s.tz)), ms });
  }
  for (const e of out) {
    const n = Date.parse(normalizeOccurredAt(e.raw));
    if (n !== e.ms) throw new Error(`generator: ${e.raw} normalizes to ${new Date(n).toISOString()}, expected ${new Date(e.ms).toISOString()}`);
  }
  return out.sort((a, b) => a.ms - b.ms || a.type.localeCompare(b.type)); // event-time order: nothing is late
}

// ---- 1. the ingest parser ------------------------------------------------------------------------------------------

const INGEST: { input: string; expect: 'accept' | 'reject'; note: string }[] = [
  { input: '2026-11-28T00:00:00Z', expect: 'accept', note: 'UTC' },
  { input: '2026-11-28T00:00:00z', expect: 'accept', note: 'lower-case z' },
  { input: '2026-11-28T05:30:00+05:30', expect: 'accept', note: 'the same instant in India' },
  { input: '2026-11-27T16:00:00-08:00', expect: 'accept', note: 'the same instant in California' },
  { input: '2026-11-28T14:00:00+14:00', expect: 'accept', note: 'the same instant at +14:00 (date already Nov 28 14:00)' },
  { input: '2026-11-28T00:00:00-00:00', expect: 'accept', note: '-00:00 (RFC 3339: UTC, local offset unknown)' },
  { input: '2026-11-28T00:00:00', expect: 'reject', note: 'no zone: would be the host\'s local time' },
  { input: '2026-11-28 00:00:00Z', expect: 'reject', note: 'space instead of T' },
  { input: '2026-11-28T05:30:00+0530', expect: 'reject', note: 'offset without colon' },
  { input: '2026-11-28T00:00:00+24:00', expect: 'reject', note: 'offset out of range' },
  { input: '2026-02-29T12:00:00Z', expect: 'reject', note: '2026 is not a leap year (Date.parse would roll it to Mar 1)' },
  { input: '2024-02-29T12:00:00Z', expect: 'accept', note: 'leap day' },
  { input: '2026-11-28T24:00:00Z', expect: 'reject', note: '24:00 (Date.parse would accept it as next midnight)' },
  { input: '2026-12-31T23:59:59.9999Z', expect: 'accept', note: 'sub-ms fraction truncated, stays in 2026' },
  { input: '2026-03-29T02:30:00+01:00', expect: 'accept', note: 'a Berlin wall time that does not exist (spring forward); the offset makes it 01:30Z' },
  { input: '2026-10-25T02:30:00+02:00', expect: 'accept', note: 'Berlin repeated hour, first pass (CEST) = 00:30Z' },
  { input: '2026-10-25T02:30:00+01:00', expect: 'accept', note: 'Berlin repeated hour, second pass (CET) = 01:30Z' },
];

const INGEST_COLS = ['input', 'expect', 'accepted', 'normalized', 'error', 'note'];

function ingestTable() {
  const rows = INGEST.map((t) => {
    try {
      return { ...t, accepted: 'accept', normalized: normalizeOccurredAt(t.input), error: '' };
    } catch (e) {
      return { ...t, accepted: 'reject', normalized: '', error: (e as Error).message };
    }
  });
  return { rows, rejected: rows.filter((r) => r.accepted === 'reject').length, unexpected: rows.filter((r) => r.accepted !== r.expect).length };
}

// ---- 3. expected windows ---------------------------------------------------------------------------------------------

const SPECS: Record<string, { size: number; slide: number }> = { '1m': { size: MIN, slide: MIN }, '1h': { size: HOUR, slide: HOUR }, '5m_s1m': { size: 5 * MIN, slide: MIN } };
function expected(evs: Ev[], w: string): Map<string, number> {
  const { size, slide } = SPECS[w];
  const m = new Map<string, number>();
  for (const e of evs) {
    // windows [s, s + size) with s a multiple of slide that contain ms
    for (let s = floorTo(e.ms, slide); s > e.ms - size; s -= slide) {
      const k = `${e.type}|${new Date(s).toISOString()}`;
      m.set(k, (m.get(k) ?? 0) + 1);
    }
  }
  return m;
}
async function mismatches(p: Pipeline, source: 'path-a' | 'path-b', w: string, exp: Map<string, number>) {
  const rows = await fetchAggregates(p.ch, source, { tenant: p.tenant, window: w, ...RANGE });
  const got = new Map(rows.map((r) => [`${r.type}|${new Date(r.windowStart).toISOString()}`, r.cnt]));
  let bad = 0;
  for (const k of new Set([...exp.keys(), ...got.keys()])) if ((exp.get(k) ?? 0) !== (got.get(k) ?? 0)) bad++;
  return { bad, rows };
}

// ---- 4. pitfalls -----------------------------------------------------------------------------------------------------

const NAIVE_COLS = ['case', 'events', 'wrong_1m', 'wrong_1h', 'wrong_utc_day'];
function naive(evs: Ev[]) {
  const by = new Map<string, { events: number; wrong_1m: number; wrong_1h: number; wrong_utc_day: number }>();
  for (const e of evs) {
    const n = Date.parse(`${e.raw.slice(0, 23)}Z`); // the offset dropped: wall clock read as UTC
    const r = by.get(e.type) ?? { events: 0, wrong_1m: 0, wrong_1h: 0, wrong_utc_day: 0 };
    r.events++;
    if (floorTo(n, MIN) !== floorTo(e.ms, MIN)) r.wrong_1m++;
    if (floorTo(n, HOUR) !== floorTo(e.ms, HOUR)) r.wrong_1h++;
    if (floorTo(n, DAY) !== floorTo(e.ms, DAY)) r.wrong_utc_day++;
    by.set(e.type, r);
  }
  return [...by.entries()].map(([k, v]) => ({ case: k, ...v }));
}

const LOCAL_COLS = ['case', 'tz', 'local_day', 'true_events', 'from_1h_windows', 'diff', 'misattributed', 'ch_local_events', 'utc_hours_in_day', 'local_hour_labels', 'labels_two_utc_hours'];

async function localDays(p: Pipeline, evs: Ev[], b1h: { type: string; windowStart: string; cnt: number }[]) {
  const out: Record<string, unknown>[] = [];
  for (const s of SWEEPS) {
    const mine = evs.filter((e) => e.type === s.name);
    const trueN = mine.filter((e) => localDate(e.ms, s.tz) === s.day).length;
    const fromWin = b1h.filter((r) => r.type === s.name && localDate(Date.parse(r.windowStart), s.tz) === s.day).reduce((a, r) => a + r.cnt, 0);
    // events whose local day differs from the local day of their 1h window's start
    const mis = mine.filter((e) => (localDate(e.ms, s.tz) === s.day) !== (localDate(floorTo(e.ms, HOUR), s.tz) === s.day)).length;
    const ch = await p.ch.query<{ n: string; hours: string; labels: string; dbl: string }>(
      `SELECT count() AS n, uniqExact(toStartOfHour(occurred_at)) AS hours,
              uniqExact(formatDateTime(occurred_at, '%H', {tz:String})) AS labels,
              (SELECT count() FROM (SELECT formatDateTime(occurred_at, '%Y-%m-%d %H', {tz:String}) AS l FROM events_raw FINAL
                 WHERE tenant_id = {t:String} AND type = {ty:String} AND toDate(occurred_at, {tz:String}) = toDate({day:String})
                 GROUP BY l HAVING uniqExact(toStartOfHour(occurred_at)) > 1)) AS dbl
       FROM events_raw FINAL WHERE tenant_id = {t:String} AND type = {ty:String} AND toDate(occurred_at, {tz:String}) = toDate({day:String})`,
      { t: p.tenant, ty: s.name, tz: s.tz, day: s.day },
    );
    out.push({
      case: s.name,
      tz: s.tz,
      local_day: s.day,
      true_events: trueN,
      from_1h_windows: fromWin,
      diff: fromWin - trueN,
      misattributed: mis,
      ch_local_events: Number(ch[0]?.n ?? 0),
      utc_hours_in_day: Number(ch[0]?.hours ?? 0),
      local_hour_labels: Number(ch[0]?.labels ?? 0),
      labels_two_utc_hours: Number(ch[0]?.dbl ?? 0),
    });
  }
  return out;
}

// ---- the run -----------------------------------------------------------------------------------------------------------

const short = (w: string) => (w === '5m_s1m' ? '5m' : w);
const RUNS_COLS = ['run', 'rep', 'start_epoch', 'produced_epoch', 'end_epoch', 'status'];
const SUMMARY_COLS = [
  'run', 'rep', 'status', 'events', 'boundary_events', 'sweep_events', 'raw_final',
  ...WINDOWS.flatMap((w) => [`b_mismatch_${short(w)}`, `a_mismatch_${short(w)}`]),
  'diffs_ref_b', 'diffs_ref_a', 'side_output', 'naive_wrong_1h', 'naive_wrong_utc_day',
  'local_misattributed_whole_hour_zones', 'local_misattributed_half_hour_zones', 'local_diff_abs', 'ch_local_mismatch',
  'ingest_rejected', 'ingest_unexpected',
];
const fmt = (v: unknown) => (v === undefined || v === null ? '' : String(v));
const row = (cols: string[], o: Record<string, unknown>) => `${cols.map((c) => fmt(o[c])).join('\t')}\n`;
const evs = buildEvents();

beforeAll(() => {
  if (!OUT) throw new Error('W11_OUT is not set (run loadtests/k6/stage-4/W11/run.sh)');
  mkdirSync(OUT, { recursive: true });
  if (!existsSync(join(OUT, 'runs.tsv'))) writeFileSync(join(OUT, 'runs.tsv'), `${RUNS_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'summary.tsv'))) writeFileSync(join(OUT, 'summary.tsv'), `${SUMMARY_COLS.join('\t')}\n`);
  // the inputs, once: every event as sent, its instant, and its expected windows
  writeFileSync(join(OUT, 'events.tsv'), `type\traw\tutc\tstart_1h\n${evs.map((e) => `${e.type}\t${e.raw}\t${new Date(e.ms).toISOString()}\t${new Date(floorTo(e.ms, HOUR)).toISOString()}`).join('\n')}\n`);
  const ing = ingestTable();
  writeFileSync(join(OUT, 'ingest.tsv'), `${INGEST_COLS.join('\t')}\n${ing.rows.map((r) => row(INGEST_COLS, r)).join('')}`);
  writeFileSync(join(OUT, 'naive.tsv'), `${NAIVE_COLS.join('\t')}\n${naive(evs).map((r) => row(NAIVE_COLS, r)).join('')}`);
  if (!existsSync(join(OUT, 'localday.tsv'))) writeFileSync(join(OUT, 'localday.tsv'), `run\t${LOCAL_COLS.join('\t')}\n`);
});

describe('W11 time pitfalls', () => {
  it.each(Array.from({ length: REPS }, (_, i) => [`#${i + 1} rep ${i + 1}`, i + 1] as const))('%s', async (_name, rep) => {
    const r: Record<string, unknown> = { run: rep, rep };
    const epochs: Record<string, number> = { start_epoch: Math.floor(Date.now() / 1000) };
    let p: Pipeline | undefined;
    try {
      p = await pipeline({ tag: 'w11', processorEnv: { METRICS_PORT } });
      const rand = mulberry32(1100 + rep);
      const golden: GoldenEvent[] = evs.map((e) => ({
        event_id: seededUuid(rand),
        tenant_id: p!.tenant,
        type: e.type,
        occurred_at: normalizeOccurredAt(e.raw), // what the API would produce
        received_at: new Date(e.ms + 300).toISOString(),
        payload: { value: 1 },
      }));
      await produceGolden(p.topics.src, golden);
      epochs.produced_epoch = Math.floor(Date.now() / 1000);
      await p.settle(golden.length);
      r.events = golden.length;
      r.boundary_events = evs.filter((e) => !e.type.startsWith('sweep_')).length;
      r.sweep_events = evs.filter((e) => e.type.startsWith('sweep_')).length;
      const raw = await p.ch.query<{ n: string }>('SELECT count() AS n FROM events_raw FINAL WHERE tenant_id = {t:String}', { t: p.tenant });
      r.raw_final = Number(raw[0]?.n ?? 0);

      let b1h: { type: string; windowStart: string; cnt: number }[] = [];
      for (const w of WINDOWS) {
        const exp = expected(evs, w);
        const b = await mismatches(p, 'path-b', w, exp);
        const a = await mismatches(p, 'path-a', w, exp);
        r[`b_mismatch_${short(w)}`] = b.bad;
        r[`a_mismatch_${short(w)}`] = a.bad;
        if (w === '1h') b1h = b.rows;
      }
      const sum = (d: Record<string, unknown[]>) => Object.values(d).reduce((s, x) => s + x.length, 0);
      r.diffs_ref_b = sum(await p.diffs('path-b', RANGE));
      r.diffs_ref_a = sum(await p.diffs('path-a', RANGE));
      const m = await p.proc.metrics();
      r.side_output = m
        .split('\n')
        .filter((l) => l.startsWith('ep_processor_side_output_total'))
        .reduce((s, l) => s + Number(l.split(' ').pop()), 0);

      const nv = naive(evs);
      r.naive_wrong_1h = nv.reduce((s, x) => s + x.wrong_1h, 0);
      r.naive_wrong_utc_day = nv.reduce((s, x) => s + x.wrong_utc_day, 0);
      const ld = await localDays(p, evs, b1h);
      for (const x of ld) appendFileSync(join(OUT, 'localday.tsv'), `${rep}\t${row(LOCAL_COLS, x)}`);
      const half = (tz: unknown) => tz === 'Asia/Kolkata' || tz === 'Asia/Kathmandu';
      r.local_misattributed_whole_hour_zones = ld.filter((x) => !half(x.tz)).reduce((s, x) => s + (x.misattributed as number), 0);
      r.local_misattributed_half_hour_zones = ld.filter((x) => half(x.tz)).reduce((s, x) => s + (x.misattributed as number), 0);
      r.local_diff_abs = ld.reduce((s, x) => s + Math.abs(x.diff as number), 0);
      r.ch_local_mismatch = ld.reduce((s, x) => s + Math.abs((x.ch_local_events as number) - (x.true_events as number)), 0);
      const ing = ingestTable();
      r.ingest_rejected = ing.rejected;
      r.ingest_unexpected = ing.unexpected;
      r.status = 'OK';
    } catch (e) {
      r.status = 'ERROR';
      r.error = (e as Error).message.slice(0, 2000);
      r.log = p?.proc.log.join('').slice(-4000);
    } finally {
      await p?.close().catch(() => undefined);
    }
    epochs.end_epoch = Math.floor(Date.now() / 1000);
    appendFileSync(join(OUT, 'runs.tsv'), row(RUNS_COLS, { ...r, ...epochs }));
    appendFileSync(join(OUT, 'summary.tsv'), row(SUMMARY_COLS, r));
    appendFileSync(join(OUT, 'runs.jsonl'), `${JSON.stringify({ ...r, ...epochs })}\n`);
    console.log(`[w11] #${rep}: ${r.status} events=${fmt(r.events)} b_mis=${fmt(r.b_mismatch_1m)}/${fmt(r.b_mismatch_1h)}/${fmt(r.b_mismatch_5m)} a_mis=${fmt(r.a_mismatch_1m)}/${fmt(r.a_mismatch_1h)}/${fmt(r.a_mismatch_5m)} naive_1h=${fmt(r.naive_wrong_1h)} local_mis(half)=${fmt(r.local_misattributed_half_hour_zones)}`);
    await sleep(3000);
  });
});
