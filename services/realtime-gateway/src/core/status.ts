// Status frames and idle signals (plan step 6.2). One timer (every second):
//   - computes the connection-level `status` frame (pipeline status, watermark, probe, freshness, draining) and sends
//     it to every connection when `pipeline` or `draining` changed, or GW_STATUS_INTERVAL_MS passed since the last one;
//   - while the pipeline is live, sends `idle` once to every subscription without a data frame for GW_SUB_IDLE_MS;
//   - refreshes the pipeline gauges.
// A new connection gets the current status right after `hello`.
//
// Status frames are small (~300 bytes) and at most one per 5 s per connection plus one per change, so they are sent
// even to a paused connection (step 4): the client then learns the pipeline state as soon as it reads again.

import type { PipelineState, StatusFrame } from '@eventpulse/realtime-protocol';
import type { FreshnessClient } from '../state/freshness.js';
import type { PipelineStatus } from '../state/pipeline-status.js';
import type { Session } from './session.js';
import type { SubscriptionIndex } from './subscriptions.js';

export interface StatusConfig {
  instance: string;
  statusIntervalMs: number;
  subIdleMs: number;
}

export interface StatusDeps {
  pipeline: PipelineStatus;
  freshness: FreshnessClient;
  index: SubscriptionIndex;
  sessions: () => Iterable<Session>;
  draining: () => boolean;
  now: () => number;
  hooks?: {
    onTick?: (p: { state: PipelineState; probeAgeS: number | null; dataAgeS: number | null }) => void;
    onBroadcast?: (changed: boolean) => void;
    onIdle?: () => void;
  };
}

export class StatusBroadcaster {
  private timer?: NodeJS.Timeout;
  private last: { pipeline: PipelineState; draining: boolean; at: number } | null = null;

  constructor(
    private readonly cfg: StatusConfig,
    private readonly d: StatusDeps,
  ) {}

  start(): void {
    this.timer = setInterval(() => this.tick(), 1_000);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
  }

  frame(): StatusFrame {
    const p = this.d.pipeline.snapshot();
    const now = this.d.now();
    return {
      type: 'status',
      ts: now,
      server_time: now,
      pipeline: p.pipeline,
      watermark_ms: p.watermark_ms,
      last_probe_at: p.last_probe_at,
      last_record_at: p.last_record_at,
      gateway: { instance: this.cfg.instance, draining: this.d.draining() },
      freshness: this.d.freshness.current(),
    };
  }

  /** The current status to one (new) connection. */
  sendTo(s: Session): void {
    s.send(this.frame());
  }

  /** One round; public for tests. */
  tick(): void {
    const f = this.frame();
    const now = f.server_time;
    this.d.hooks?.onTick?.({ state: f.pipeline, probeAgeS: this.d.pipeline.probeAgeS(), dataAgeS: this.d.pipeline.dataAgeS() });
    const changed = !this.last || this.last.pipeline !== f.pipeline || this.last.draining !== f.gateway.draining;
    if (changed || now - this.last!.at >= this.cfg.statusIntervalMs) {
      const text = JSON.stringify(f);
      for (const s of this.d.sessions()) if (!s.closed) s.sendText(text, 'status');
      this.last = { pipeline: f.pipeline, draining: f.gateway.draining, at: now };
      this.d.hooks?.onBroadcast?.(changed);
    }
    if (f.pipeline === 'live') {
      const n = this.d.index.sendIdle(now, this.cfg.subIdleMs);
      for (let i = 0; i < n; i++) this.d.hooks?.onIdle?.();
    }
  }
}
