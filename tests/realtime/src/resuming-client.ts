// A client that behaves as the protocol tells clients to (docs/realtime-protocol.md §6): it tracks seq per
// subscription with the shared SeqTracker, asks for a resync on a gap, and on reconnect subscribes again with
// `resume: {session, boot, seq}`. Its view (key -> value) must always end equal to a fresh snapshot.

import { SeqTracker } from '@eventpulse/realtime-protocol';
import type { WsClient } from './ws.js';

export interface SubSpec {
  id: string;
  metric: string;
  window: string;
  types: string[];
}

export class ResumingClient {
  session = '';
  boot = '';
  readonly trackers = new Map<string, SeqTracker>();
  readonly views = new Map<string, Map<string, number | null>>();
  /** Every frame applied, ignored, or seen as a gap, for the assertions. */
  readonly log: { sub: string; type: string; seq?: number; action: string; reason?: string }[] = [];
  resyncsAsked = 0;
  private ws: WsClient | null = null;

  constructor(
    private readonly connect: () => Promise<WsClient>,
    readonly specs: SubSpec[],
  ) {
    for (const s of specs) {
      this.trackers.set(s.id, new SeqTracker());
      this.views.set(s.id, new Map());
    }
  }

  get client(): WsClient {
    return this.ws!;
  }

  /** Connects (first time: plain subscribes; later: with resume) and waits for every subscription's first frame. */
  async open(): Promise<void> {
    const resume = this.session !== '';
    const c = await this.connect();
    this.ws = c;
    const hello = await c.next((f) => f.type === 'hello');
    const seen = c.frames.length;
    c.ws.on('message', (d) => this.onFrame(c, JSON.parse(d.toString())));
    for (const f of c.frames.slice(c.frames.indexOf(hello) + 1, seen)) this.onFrame(c, f);
    for (const s of this.specs) {
      const last = this.trackers.get(s.id)!.last;
      c.send({ type: 'subscribe', ...s, ...(resume && last !== undefined ? { resume: { session: this.session, boot: this.boot, seq: last } } : {}) });
    }
    for (const s of this.specs) await c.next((f) => (f.type === 'resumed' || f.type === 'snapshot') && f.sub === s.id);
    this.session = hello.session;
    this.boot = hello.boot;
  }

  private onFrame(c: WsClient, f: any): void {
    if (c !== this.ws || typeof f.sub !== 'string') return;
    const t = this.trackers.get(f.sub);
    const view = this.views.get(f.sub);
    if (!t || !view) return;
    if (f.type === 'resumed') {
      t.onResumed(f.from);
      return void this.log.push({ sub: f.sub, type: f.type, action: 'control' });
    }
    if (f.type === 'error') {
      // As a real client: a limited resync is asked again after the interval, while the gap is still open.
      if (f.code === 'resync_limited') setTimeout(() => t.resyncing && c === this.ws && c.send({ type: 'resync', sub: f.sub }), 2100).unref();
      return void this.log.push({ sub: f.sub, type: f.type, action: f.code });
    }
    const a = t.onFrame(f);
    this.log.push({ sub: f.sub, type: f.type, seq: f.seq, action: a, reason: f.reason });
    if (a === 'gap') {
      this.resyncsAsked++;
      c.send({ type: 'resync', sub: f.sub });
      return;
    }
    if (a !== 'apply' || f.type === 'resync') return;
    if (f.type === 'snapshot') view.clear();
    for (const k of f.remove ?? []) view.delete(k);
    for (const d of f.data ?? []) view.set(d.key, d.v);
  }

  close(): void {
    this.ws?.ws.terminate();
  }
}

/** key -> value of a snapshot frame. */
export const snapshotView = (f: any) => new Map<string, number | null>(f.data.map((d: any) => [d.key, d.v]));
