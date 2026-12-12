// What the gateway does with one client frame (plan step 1.4), transport-neutral (WS frames; SSE has no client frames,
// its subscriptions come from the URL and go through subscribe() directly).
//
//   rate        GW_CLIENT_MSG_RATE per connection: over it -> error limit (frame dropped); 3 breaches in 10 s -> 4008
//   invalid     error bad_request; a tenant field -> error forbidden (connection kept, counted); 5 invalid -> 4400
//   subscribe   duplicate id -> bad_request; GW_MAX_SUBS_PER_CONN -> limit; otherwise registered in the index, which
//               answers with the snapshot (step 2). The subscription's tenant is the session's: there is no other
//               place it could come from.
//   unsubscribe unknown id -> bad_request
//   ping        pong { ts, server_time }

import { CloseCode, parseClientFrame } from '@eventpulse/realtime-protocol';
import type { ErrorCode, ErrorFrame, SubscribeFrame } from '@eventpulse/realtime-protocol';
import type { GatewayConfig } from '../config.js';
import type { Logger } from '../log.js';
import type { GatewayMetrics } from '../metrics.js';
import type { Session } from './session.js';
import type { SubscriptionIndex } from './subscriptions.js';

export const MAX_BAD_FRAMES = 5;
export const MAX_RATE_BREACHES = 3;

export class FrameHandler {
  constructor(
    private readonly cfg: GatewayConfig,
    private readonly metrics: GatewayMetrics,
    private readonly log: Logger,
    private readonly index: SubscriptionIndex,
    private readonly now: () => number = Date.now,
  ) {}

  /** One text frame from the client. Oversize frames never get here (ws maxPayload closes with 1009). */
  handle(s: Session, raw: string): void {
    if (s.closed) return;
    if (!s.takeMessageToken()) {
      this.metrics.clientFrames.labels('any', 'rate_limited').inc();
      if (s.breach() >= MAX_RATE_BREACHES) return this.close(s, CloseCode.POLICY, 'client message rate exceeded');
      return this.error(s, 'limit', `at most ${this.cfg.limits.clientMsg.ratePerS} messages per second`);
    }
    const r = parseClientFrame(raw, { windows: this.cfg.windows });
    if (!r.ok) {
      this.metrics.clientFrames.labels(frameType(raw), r.code).inc();
      if (r.code === 'forbidden') {
        this.metrics.forbidden.labels('client_tenant').inc();
        this.log.warn('client sent a tenant field', { session: s.id, tenant: s.tenant });
      }
      this.error(s, r.code, r.message, r.sub);
      if (++s.badFrames >= MAX_BAD_FRAMES) this.close(s, CloseCode.PROTOCOL_ERROR, 'too many invalid frames');
      return;
    }
    const f = r.frame;
    switch (f.type) {
      case 'ping':
        this.metrics.clientFrames.labels('ping', 'ok').inc();
        s.send({ type: 'pong', ...(f.ts !== undefined ? { ts: f.ts } : {}), server_time: this.now() });
        return;
      case 'subscribe': {
        const err = this.subscribe(s, f);
        this.metrics.clientFrames.labels('subscribe', err ? (err === 'limit' ? 'limit' : 'bad_request') : 'ok').inc();
        return;
      }
      case 'resync': {
        const r = this.index.clientResync(s, f.sub, this.cfg.resyncMinIntervalMs);
        this.metrics.clientFrames.labels('resync', r === 'ok' ? 'ok' : r === 'limited' ? 'limit' : 'bad_request').inc();
        if (r === 'limited') return this.error(s, 'resync_limited', `at most one resync per ${this.cfg.resyncMinIntervalMs} ms per subscription`, f.sub);
        if (r === 'unknown') return this.error(s, 'bad_request', 'no subscription with this id', f.sub);
        return;
      }
      case 'unsubscribe': {
        const sub = s.subs.get(f.id);
        if (!sub) {
          this.metrics.clientFrames.labels('unsubscribe', 'bad_request').inc();
          return this.error(s, 'bad_request', 'no subscription with this id', f.id);
        }
        s.subs.delete(f.id);
        this.index.unsubscribe(s, f.id);
        this.metrics.clientFrames.labels('unsubscribe', 'ok').inc();
        this.metrics.subscriptions.labels(sub.channel).dec();
        return;
      }
    }
  }

  /** Adds a subscription (WS frame or SSE URL). Returns the error code sent, or null. */
  subscribe(s: Session, f: SubscribeFrame): ErrorCode | null {
    if (s.subs.has(f.id)) {
      this.error(s, 'bad_request', 'a subscription with this id exists', f.id);
      return 'bad_request';
    }
    if (s.subs.size >= this.cfg.limits.maxSubsPerConn) {
      this.error(s, 'limit', `at most ${this.cfg.limits.maxSubsPerConn} subscriptions per connection`, f.id);
      return 'limit';
    }
    s.subs.set(f.id, f);
    this.metrics.subscriptions.labels(f.channel).inc();
    this.index.subscribe(s, f);
    return null;
  }

  private error(s: Session, code: ErrorCode, message: string, sub?: string): void {
    const e: ErrorFrame = { type: 'error', code, message, ...(sub ? { sub } : {}) };
    s.send(e);
  }

  private close(s: Session, code: number, reason: string): void {
    this.metrics.closes.labels(String(code)).inc();
    s.close(code, reason);
  }
}

/** The frame's type for the metric label, from a small fixed set (never client text). */
function frameType(raw: string): string {
  const m = /"type"\s*:\s*"(subscribe|unsubscribe|ping|resync)"/.exec(raw.slice(0, 200));
  return m ? m[1] : 'other';
}
