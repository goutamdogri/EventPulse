import { createEntityAdapter, createSlice, current, isDraft, type EntityState } from '@reduxjs/toolkit';
import type { WireCell } from '@eventpulse/realtime-protocol';
import { framesFlushed, realtimeStopped, subscriptionEnded } from '../realtime/realtimeActions';

// Live aggregate series (dashboard plan step 2). One entity per subscription and event type; the points are plain
// arrays (serializable state), sorted by window start, never longer than SERIES_CAP. A snapshot replaces a
// subscription's series; an update upserts points by window start; a remove drops a point.

/** Points kept per series: 10 min at one point per second, far above the gateway's 60 retained windows. */
export const SERIES_CAP = 600;

let cap = SERIES_CAP;
/** `?cap=0` (dev and perf builds, experiment U7's "before"): Infinity, so series are never trimmed. */
export function setSeriesCap(n: number): void {
  cap = n;
}

export interface Series {
  /** `<sub>:<type>` */
  key: string;
  sub: string;
  type: string;
  metric: string;
  window: string;
  /** window starts, epoch ms, ascending */
  t: number[];
  /** values, aligned with t; null where the metric has no value */
  v: (number | null)[];
  /** newest data timestamp of the series (data age) */
  dts: number;
}

/** What the store keeps per aggregates subscription. */
export interface SubMeta {
  window: string;
  metric: string;
  /** step 7 top-N list from the gateway, highest first */
  top?: string[];
  truncated: boolean;
  /** waiting for a snapshot after a gap or a server resync */
  resyncing: boolean;
  /** newest dts over the subscription */
  dts?: number;
  /** local time the subscription's data last changed */
  updatedAt?: number;
}

export const seriesAdapter = createEntityAdapter<Series, string>({ selectId: (s) => s.key });

export interface SeriesState extends EntityState<Series, string> {
  subs: Record<string, SubMeta>;
}

const initialState: SeriesState = seriesAdapter.getInitialState({ subs: {} });

export const seriesKey = (sub: string, type: string) => `${sub}:${type}`;

/** A cell key is `<type>|<window_start>`; the start is the part after the LAST `|` (protocol §4.2). */
export function parseCellKey(key: string): { type: string; ws: number } | null {
  const i = key.lastIndexOf('|');
  if (i <= 0) return null;
  const ws = Number(key.slice(i + 1));
  return Number.isFinite(ws) ? { type: key.slice(0, i), ws } : null;
}

/**
 * Insert or replace the point at `ws`, keeping `t` ascending, then trim the oldest past `cap`. Works in place on Immer
 * drafts. The common case, a later window, is an append.
 */
export function pushCapped(s: Pick<Series, 't' | 'v'>, ws: number, v: number | null, max = cap): void {
  const n = s.t.length;
  if (n === 0 || ws > s.t[n - 1]!) {
    s.t.push(ws);
    s.v.push(v);
  } else {
    let lo = 0;
    let hi = n;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (s.t[mid]! < ws) lo = mid + 1;
      else hi = mid;
    }
    if (s.t[lo] === ws) s.v[lo] = v;
    else {
      s.t.splice(lo, 0, ws);
      s.v.splice(lo, 0, v);
    }
  }
  const over = s.t.length - max;
  if (over > 0) {
    s.t.splice(0, over);
    s.v.splice(0, over);
  }
}

function removePoint(s: Pick<Series, 't' | 'v'>, ws: number): void {
  const i = s.t.indexOf(ws);
  if (i >= 0) {
    s.t.splice(i, 1);
    s.v.splice(i, 1);
  }
}

function newSeries(sub: string, type: string, meta: SubMeta): Series {
  return { key: seriesKey(sub, type), sub, type, metric: meta.metric, window: meta.window, t: [], v: [], dts: 0 };
}

/**
 * Apply a batch of cells. Each touched series is rebuilt once as plain arrays and assigned back to the draft: working
 * point by point on Immer's proxied arrays (push, then splice at the cap) cost ~86 ms per flush of 100 cells at the cap.
 */
function applyCells(state: SeriesState, sub: string, meta: SubMeta, cells: WireCell[]): void {
  const byType = new Map<string, WireCell[]>();
  for (const c of cells) {
    const list = byType.get(c.t);
    if (list) list.push(c);
    else byType.set(c.t, [c]);
  }
  for (const [type, list] of byType) {
    const id = seriesKey(sub, type);
    if (!state.entities[id]) seriesAdapter.addOne(state, newSeries(sub, type, meta));
    const s = state.entities[id]!;
    const next = { t: plain(s.t), v: plain(s.v) };
    let dts = s.dts;
    list.sort((a, b) => a.ws - b.ws);
    for (const c of list) {
      pushCapped(next, c.ws, c.v);
      if (c.dts > dts) dts = c.dts;
    }
    s.t = next.t;
    s.v = next.v;
    s.dts = dts;
  }
}

/** A plain, mutable copy of an array that may be an Immer draft. */
const plain = <T>(a: T[]): T[] => (isDraft(a) ? (current(a as never) as T[]).slice() : a.slice());

function dropSub(state: SeriesState, sub: string): void {
  seriesAdapter.removeMany(
    state,
    state.ids.filter((id) => state.entities[id]!.sub === sub),
  );
  delete state.subs[sub];
}

export const seriesSlice = createSlice({
  name: 'series',
  initialState,
  reducers: {},
  extraReducers: (b) => {
    b.addCase(framesFlushed, (state, { payload }) => {
      for (const batch of payload.batches) {
        if (batch.channel !== 'aggregates') continue;
        const { sub } = batch;
        if (batch.snapshot) {
          const snap = batch.snapshot;
          dropSub(state, sub);
          state.subs[sub] = {
            window: snap.window,
            metric: snap.metric,
            top: snap.top,
            truncated: snap.truncated,
            resyncing: false,
          };
          applyCells(state, sub, state.subs[sub], snap.data);
        }
        const meta = state.subs[sub];
        if (!meta) continue; // updates before any snapshot have no base (the core never lets them through)
        for (const key of batch.removes) {
          const k = parseCellKey(key);
          const s = k && state.entities[seriesKey(sub, k.type)];
          if (!s || !k) continue;
          removePoint(s, k.ws);
          if (s.t.length === 0) seriesAdapter.removeOne(state, s.key);
        }
        applyCells(state, sub, meta, batch.upserts);
        if (batch.top) meta.top = batch.top;
        if (batch.resyncing !== undefined) meta.resyncing = batch.resyncing;
        if (batch.newestDts !== undefined && (meta.dts === undefined || batch.newestDts > meta.dts))
          meta.dts = batch.newestDts;
        if (batch.snapshot || batch.upserts.length || batch.removes.length) meta.updatedAt = payload.receivedAt;
      }
    });
    b.addCase(subscriptionEnded, (state, { payload }) => dropSub(state, payload.id));
    b.addCase(realtimeStopped, () => initialState);
  },
});

export const seriesSelectors = seriesAdapter.getSelectors();
