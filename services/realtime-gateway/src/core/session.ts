// One authenticated client connection (WS or SSE). Holds the tenant from the ticket (the ONLY tenant this session can
// ever read), its subscriptions, and its per-connection limits. Transport-neutral: it writes serialized frames to a
// Transport.

import { randomBytes } from 'node:crypto';
import type { ServerFrame, SubscribeFrame } from '@eventpulse/realtime-protocol';
import type { Rate } from '../config.js';
import { TokenBucket } from '../limits/buckets.js';
import type { Transport, TransportKind } from '../transport/types.js';

export interface SessionInit {
  tenant: string;
  /** Key-hash prefix of the API key the ticket was issued for (revocation). */
  kh: string;
  ip: string;
  transport: Transport;
  clientMsg: Rate;
  now?: () => number;
}

export class Session {
  /** 128-bit random: also the resume handle from step 5, so it must not be guessable. */
  readonly id = randomBytes(16).toString('base64url');
  readonly tenant: string;
  readonly kh: string;
  readonly ip: string;
  readonly transport: Transport;
  readonly openedAt: number;
  readonly subs = new Map<string, SubscribeFrame>();
  /** Client frames that failed validation (bad_request or forbidden). */
  badFrames = 0;
  /** Times the client frame rate was exceeded (timestamps, last 10 s). */
  readonly rateBreaches: number[] = [];
  lastPongAt: number;
  lastHeartbeatAt: number;
  closed = false;
  closeCode: number | null = null;
  private readonly msgBucket: TokenBucket;
  private readonly now: () => number;

  constructor(i: SessionInit) {
    this.now = i.now ?? Date.now;
    this.tenant = i.tenant;
    this.kh = i.kh;
    this.ip = i.ip;
    this.transport = i.transport;
    this.openedAt = this.now();
    this.lastPongAt = this.openedAt;
    this.lastHeartbeatAt = this.openedAt;
    this.msgBucket = new TokenBucket(i.clientMsg, this.now);
  }

  get kind(): TransportKind {
    return this.transport.kind;
  }

  send(frame: ServerFrame | Record<string, unknown>): void {
    if (!this.closed) this.transport.send(JSON.stringify(frame));
  }

  /** One client frame may be processed (per-connection frame rate). */
  takeMessageToken(): boolean {
    return this.msgBucket.take();
  }

  /** Records a rate breach; returns how many happened in the last 10 s. */
  breach(): number {
    const t = this.now();
    this.rateBreaches.push(t);
    while (this.rateBreaches.length && this.rateBreaches[0] < t - 10_000) this.rateBreaches.shift();
    return this.rateBreaches.length;
  }

  /** Server-side close. Idempotent; the registry is told through the transport's close event. */
  close(code: number, reason: string): void {
    if (this.closed) return;
    this.closed = true;
    this.closeCode = code;
    this.transport.close(code, reason);
  }

  terminate(): void {
    if (this.closed) return;
    this.closed = true;
    this.transport.terminate();
  }
}
