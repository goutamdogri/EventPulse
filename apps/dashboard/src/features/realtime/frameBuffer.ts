import type { ServerFrame, WireAlert, WireCell, WireUsage } from '@eventpulse/realtime-protocol';
import type { FlushPayload, SubBatch } from './realtimeActions';

// Frames waiting for the next flush (dashboard plan step 2). Plain class: no Redux, no React. Per subscription it keeps
// the latest row per key, so 1,000 updates of one cell between two flushes cost one row in the store. A snapshot
// replaces whatever was pending for its subscription. drain() hands everything over as one payload and empties it.

type Channel = SubBatch['channel'];
type Row = WireCell | WireAlert | WireUsage;

interface Pending {
  channel: Channel;
  snapshot?: SubBatch['snapshot'];
  top?: string[];
  upserts: Map<string, Row>;
  removes: Set<string>;
  resyncing?: boolean;
  newestDts?: number;
}

export class FrameBuffer {
  private pending = new Map<string, Pending>();
  private receivedAt = 0;
  /** frames taken in since the last drain (for the debug view and tests) */
  framesIn = 0;

  private readonly channelOf: (sub: string) => Channel | undefined;

  /** `channelOf` names a subscription's channel (update frames do not carry it). */
  constructor(channelOf: (sub: string) => Channel | undefined) {
    this.channelOf = channelOf;
  }

  get size(): number {
    return this.pending.size;
  }

  /** A snapshot, update or resync frame that passed the sequence check. Other frames are ignored. */
  add(f: ServerFrame, receivedAt: number): void {
    if (f.type !== 'snapshot' && f.type !== 'update' && f.type !== 'resync') return;
    const channel = this.channelOf(f.sub);
    if (!channel) return; // unsubscribed meanwhile
    this.framesIn++;
    this.receivedAt = Math.max(this.receivedAt, receivedAt);
    if (f.type === 'resync') return this.setResyncing(f.sub, true);

    const p = this.slot(f.sub, channel);
    if (f.type === 'snapshot') {
      p.upserts.clear();
      p.removes.clear();
      p.top = undefined;
      p.newestDts = undefined;
      if ('channel' in f && f.channel === 'alerts')
        p.snapshot = { data: f.data, recent_ms: f.recent_ms, reason: f.reason };
      else if ('channel' in f && f.channel === 'usage')
        p.snapshot = { data: f.data, window_s: f.window_s, reason: f.reason };
      else if ('window' in f) {
        p.snapshot = {
          data: f.data,
          window: f.window,
          metric: f.metric,
          top: f.top,
          truncated: f.truncated,
          reason: f.reason,
        };
        p.newestDts = maxDts(f.data, undefined);
      }
      return;
    }
    for (const key of f.remove ?? []) {
      p.upserts.delete(key);
      p.removes.add(key);
    }
    for (const row of f.data) {
      p.upserts.set(row.key, row);
      p.removes.delete(row.key);
    }
    if (channel === 'aggregates') p.newestDts = maxDts(f.data as WireCell[], p.newestDts);
    if ('top_changed' in f && f.top_changed && f.top) p.top = f.top;
  }

  setResyncing(sub: string, resyncing: boolean): void {
    const channel = this.channelOf(sub);
    if (!channel) return;
    this.slot(sub, channel).resyncing = resyncing;
  }

  /** Forget a subscription's pending frames (it was unsubscribed). */
  drop(sub: string): void {
    this.pending.delete(sub);
  }

  /** Everything pending, as one action payload; empties the buffer. */
  drain(): FlushPayload {
    const batches: SubBatch[] = [];
    for (const [sub, p] of this.pending) {
      const base = {
        sub,
        upserts: [...p.upserts.values()],
        removes: [...p.removes],
        ...(p.resyncing !== undefined ? { resyncing: p.resyncing } : {}),
        ...(p.newestDts !== undefined ? { newestDts: p.newestDts } : {}),
      };
      batches.push({
        ...base,
        channel: p.channel,
        ...(p.snapshot ? { snapshot: p.snapshot } : {}),
        ...(p.top ? { top: p.top } : {}),
      } as SubBatch);
    }
    const out = { receivedAt: this.receivedAt, batches };
    this.pending = new Map();
    this.framesIn = 0;
    return out;
  }

  private slot(sub: string, channel: Channel): Pending {
    let p = this.pending.get(sub);
    if (!p) {
      p = { channel, upserts: new Map(), removes: new Set() };
      this.pending.set(sub, p);
    }
    return p;
  }
}

function maxDts(rows: WireCell[], start: number | undefined): number | undefined {
  let m = start;
  for (const r of rows) if (m === undefined || r.dts > m) m = r.dts;
  return m;
}
