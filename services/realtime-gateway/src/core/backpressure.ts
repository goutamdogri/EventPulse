// Backpressure and the slow-client policy (S9-F3, plan step 4). Per connection, on the bytes the transport has queued
// for the client and not yet written (WS bufferedAmount, SSE res.writableLength):
//
//   SENDING --buffered > HIGH------> PAUSED --buffered < LOW--> SENDING (pending flushed as ONE update per subscription)
//   PAUSED  --paused > GRACE-------> CLOSED slow (error slow + close 4009; terminated 2 s later if still open)
//   any     --buffered > HARD------> TERMINATED (no close handshake: the buffer is already full)
//   node    --sum buffered > TOTAL-> close the largest buffers first (4009, reason node_guard) until under it
//
// HIGH/LOW hysteresis: a connection oscillating between them does not flap. While PAUSED, updates of its subscriptions
// are merged into a per-subscription pending map (latest value per key, as the group's dirty map): its size is bounded
// by the key space of the subscription, not by how long the pause lasts. Above GW_PENDING_MAX_CELLS the map is dropped
// and the subscription gets a fresh snapshot on resume (step 5 turns that into `resync`). A subscribe on a paused
// connection is answered after it resumes.
//
// Nothing here waits for a client: the tick loop only calls send() (non-blocking) or writes a pending map, so one
// stalled client cannot delay another.

import type { WireCell } from '@eventpulse/realtime-protocol';
import type { Session } from './session.js';
import type { Subscription } from './subscriptions.js';

export interface BackpressureConfig {
  /** false (GW_BACKPRESSURE=off, dev only): always send, never pause or close. */
  enabled: boolean;
  highBytes: number;
  lowBytes: number;
  hardBytes: number;
  graceMs: number;
  pendingMaxCells: number;
  totalMaxBytes: number;
}

export type SlowReason = 'grace' | 'hard' | 'node_guard';

export interface BackpressureDeps {
  now: () => number;
  /** Every open session (node guard). */
  sessions: () => Iterable<Session>;
  subsOf: (s: Session) => Iterable<Subscription>;
  /** Paused connection is below LOW again: send what its subscriptions missed. */
  resume: (s: Session) => void;
  /** Close a slow client (the gateway sends `error slow`, closes 4009 or terminates, and counts it). */
  slow: (s: Session, reason: SlowReason) => void;
  hooks?: {
    onPaused?(): void;
    onOverflow?(): void;
    onSample?(stats: { total: number; paused: number; pendingCells: number; perConnection: number[] }): void;
  };
}

/** How often paused connections are checked (resume, grace, hard cap), and how many checks per node-guard pass. */
export const CHECK_MS = 25;
const GUARD_EVERY = 10;

export class Backpressure {
  private readonly paused = new Set<Session>();
  private timer: NodeJS.Timeout | null = null;
  private checks = 0;

  constructor(
    readonly cfg: BackpressureConfig,
    private readonly d: BackpressureDeps,
  ) {}

  get pausedCount(): number {
    return this.paused.size;
  }

  start(): void {
    if (this.timer) return; // with the policy off it still samples (metrics: the growth U2 wants to see)
    this.timer = setInterval(() => this.check(), CHECK_MS);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  isPaused(s: Session): boolean {
    return s.paused;
  }

  /** Before a frame to this connection: send it now, keep it as pending, or drop it (connection gone). */
  admit(s: Session): 'send' | 'queue' | 'gone' {
    if (s.closed) return 'gone';
    if (!this.cfg.enabled) return 'send';
    const b = s.transport.bufferedBytes();
    if (b > this.cfg.hardBytes) {
      this.forget(s);
      this.d.slow(s, 'hard');
      return 'gone';
    }
    if (s.paused) return 'queue';
    if (b > this.cfg.highBytes) {
      this.pause(s);
      return 'queue';
    }
    return 'send';
  }

  /** Merges one update into the subscription's pending state (latest per key). */
  queue(sub: Subscription, data: WireCell[], remove: string[]): void {
    if (sub.needsSnapshot) return; // a fresh snapshot replaces all of it
    for (const k of remove) {
      sub.pending.delete(k);
      sub.pendingRemove.add(k);
    }
    for (const c of data) {
      sub.pending.set(c.key, c);
      sub.pendingRemove.delete(c.key);
    }
    if (sub.pending.size + sub.pendingRemove.size > this.cfg.pendingMaxCells) {
      sub.pending.clear();
      sub.pendingRemove.clear();
      sub.needsSnapshot = true;
      this.d.hooks?.onOverflow?.();
    }
  }

  /** The connection closed: nothing to resume. */
  forget(s: Session): void {
    this.paused.delete(s);
    s.paused = false;
  }

  private pause(s: Session): void {
    s.paused = true;
    s.pausedAt = this.d.now();
    this.paused.add(s);
    this.d.hooks?.onPaused?.();
  }

  /** Paused connections: resume below LOW, close after the grace, terminate above HARD. Then, sometimes, the guard. */
  check(): void {
    const now = this.d.now();
    if (!this.cfg.enabled) {
      if (++this.checks % GUARD_EVERY === 0) this.guard();
      return;
    }
    for (const s of [...this.paused]) {
      if (s.closed) {
        this.forget(s);
        continue;
      }
      const b = s.transport.bufferedBytes();
      if (b > this.cfg.hardBytes) {
        this.forget(s);
        this.d.slow(s, 'hard');
      } else if (b < this.cfg.lowBytes) {
        this.forget(s);
        this.d.resume(s);
      } else if (now - s.pausedAt > this.cfg.graceMs) {
        this.forget(s);
        this.d.slow(s, 'grace');
      }
    }
    if (++this.checks % GUARD_EVERY === 0) this.guard();
  }

  /** Node-wide: total buffered over every connection; above the limit, the largest buffers go first. */
  guard(): void {
    const conns: { s: Session; b: number }[] = [];
    let total = 0;
    for (const s of this.d.sessions()) {
      if (s.closed) continue;
      const b = s.transport.bufferedBytes();
      total += b;
      conns.push({ s, b });
    }
    let pendingCells = 0;
    for (const s of this.paused) for (const sub of this.d.subsOf(s)) pendingCells += sub.pending.size;
    this.d.hooks?.onSample?.({ total, paused: this.paused.size, pendingCells, perConnection: conns.map((c) => c.b) });
    if (!this.cfg.enabled || total <= this.cfg.totalMaxBytes) return;
    conns.sort((x, y) => y.b - x.b);
    for (const c of conns) {
      if (total <= this.cfg.totalMaxBytes) break;
      this.forget(c.s);
      this.d.slow(c.s, 'node_guard');
      total -= c.b; // freed once the socket is gone (close, then terminate after 2 s at most)
    }
  }
}
