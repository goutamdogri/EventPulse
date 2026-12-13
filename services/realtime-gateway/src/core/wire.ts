// Serialize once, share the payload (S9-F9, plan step 9.2).
//
//   update    a group's frame differs between members only in `sub`, `seq` and `ts`. The rest (`data`, `remove`,
//             `top_changed`, `top`) is serialized ONCE per group flush (UpdatePayload.tail) and every member's frame is
//             `{"type":"update","sub":<id>,"seq":<n>,"ts":<t>,` + tail: byte-identical to JSON.stringify of the whole
//             frame (same key order), without 1,000 stringifies of the same cells for 1,000 dashboards.
//   snapshot  the projected `data` of a view (tenant, spec, metric, types or top list; alerts: tenant) is serialized
//             once and cached until the next change of that view, at most one scheduler tick: a reconnect wave of
//             1,000 clients of one tenant builds it once (SnapshotCache), without asking the Query API anything.
//
// Members that are paused (backpressure) or detached merge the payload's CELLS into their pending map, never strings:
// what they get later is one fresh frame of the latest values.

import type { WireItem } from './scheduler.js';

/**
 * `{...head, [key]: <raw>, ...tail}` as JSON, `raw` being already serialized JSON. Byte-identical to JSON.stringify of
 * that object (undefined fields are left out the same way).
 */
export function spliceJson(head: Record<string, unknown>, key: string, raw: string, tail?: Record<string, unknown>): string {
  const h = JSON.stringify(head);
  const t = tail ? JSON.stringify(tail) : '{}';
  return `${h.length > 2 ? `${h.slice(0, -1)},` : '{'}${JSON.stringify(key)}:${raw}${t.length > 2 ? `,${t.slice(1)}` : '}'}`;
}

/** Called once per serialization: kind, seconds; `reused` calls count the frames that did not serialize again. */
export type SerializeHook = (kind: 'update' | 'snapshot', seconds: number | null) => void;

/** One group flush: the items for pending maps, and the serialized tail shared by every member's frame. */
export class UpdatePayload {
  private text: string | null = null;
  private bytes = 0;

  constructor(
    readonly data: WireItem[],
    readonly remove: string[],
    readonly top?: string[],
  ) {}

  /** `"data":[...](,"remove":[...])(,"top_changed":true,"top":[...])}`, built on first use. */
  tail(hook?: SerializeHook): { text: string; bytes: number } {
    if (this.text === null) {
      const t0 = performance.now();
      const rest: Record<string, unknown> = {};
      if (this.remove.length) rest.remove = this.remove;
      if (this.top) {
        rest.top_changed = true;
        rest.top = this.top;
      }
      this.text = spliceJson({}, 'data', JSON.stringify(this.data), rest).slice(1);
      this.bytes = Buffer.byteLength(this.text);
      hook?.('update', (performance.now() - t0) / 1000);
    } else hook?.('update', null);
    return { text: this.text, bytes: this.bytes };
  }
}

/** One member's update frame from the shared tail. Equals JSON.stringify({type, sub, seq, ts, data, remove?, ...}). */
export function updateFrame(sub: string, seq: number, ts: number, p: UpdatePayload, hook?: SerializeHook): { text: string; bytes: number } {
  const tail = p.tail(hook);
  const head = `{"type":"update","sub":${JSON.stringify(sub)},"seq":${seq},"ts":${ts},`;
  return { text: head + tail.text, bytes: head.length + tail.bytes }; // head is ASCII (sub ids match SUB_ID_PATTERN)
}

interface CachedView {
  json: string;
  cells: number;
  at: number;
}

/**
 * Serialized snapshot data per view, dropped by the next change of its route (tenant + spec, or the tenant's alerts)
 * and after `ttlMs` (one scheduler tick) whatever happens: alert snapshots depend on the clock (recent_ms). Held
 * entries never outlive one ttl (the cache is emptied as a whole), so its memory is bounded by one tick's snapshots.
 */
export class SnapshotCache {
  private readonly byRoute = new Map<string, Map<string, CachedView>>();
  /** The whole cache is dropped once per ttl, so views nobody asks for again never pile up. */
  private clearedAt = -Infinity;

  constructor(
    private readonly ttlMs: number,
    private readonly clock: () => number = () => performance.now(),
  ) {}

  get(route: string, view: string, build: () => WireItem[], hook?: SerializeHook): { json: string; cells: number } {
    const now = this.clock();
    if (now - this.clearedAt >= this.ttlMs) {
      this.byRoute.clear();
      this.clearedAt = now;
    }
    let views = this.byRoute.get(route);
    const hit = views?.get(view);
    if (hit && now - hit.at < this.ttlMs) {
      hook?.('snapshot', null);
      return hit;
    }
    const data = build();
    const t0 = performance.now();
    const entry = { json: JSON.stringify(data), cells: data.length, at: now };
    hook?.('snapshot', (performance.now() - t0) / 1000);
    if (!views) this.byRoute.set(route, (views = new Map()));
    views.set(view, entry);
    return entry;
  }

  invalidate(route: string): void {
    this.byRoute.delete(route);
  }

  get size(): number {
    let n = 0;
    for (const v of this.byRoute.values()) n += v.size;
    return n;
  }
}

/** 6 significant digits: no float noise (0.30000000000000004) on the wire. Integers stay as they are. */
export function round6(v: number): number {
  return Number.isInteger(v) ? v : Number(v.toPrecision(6));
}
