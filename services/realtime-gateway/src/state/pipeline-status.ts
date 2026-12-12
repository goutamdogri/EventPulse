// Pipeline status (plan step 6.1): is the pipeline behind the data moving, as far as this gateway can tell?
//
// Inputs, all from aggregates.out as this gateway reads it:
//   probe aggregates   records of the reserved tenant __probe. The query-api prober posts a marker event every
//                      PROBE_INTERVAL_MS (5 s); the processor aggregates it like any event. Newest emitted_at =
//                      last_probe_at: a probe aggregate keeps coming only while ingest -> Kafka -> processor -> Kafka
//                      all work.
//   any record         newest emitted_at of any tenant = last_record_at (ep_gw_data_age_seconds)
//   watermark          newest stamped watermark_ms per source partition (src_partition); watermark_ms = the min over
//                      the ACTIVE partitions (a record emitted in the last WATERMARK_ACTIVE_MS, 5 min). An events.raw
//                      partition without events keeps its watermark for days (it only moves with events): counting
//                      it made the value days old on the dev stack. An idle partition holds no data that can be late.
//   consumer           lag of this gateway's own reader (sum over partitions) and whether warm-up is done
//
// Status (first match):
//   lagging   warm-up not done, or the gateway's own lag >= GW_PIPELINE_LAG_MAX: values are late because of US
//   unknown   no probe aggregate seen since start (prober off: FRESHNESS_PROBE=false). Never `live` without a probe
//   stalled   the newest probe aggregate is older than GW_PIPELINE_STALE_MS (15 s): processor, Kafka or ingest stopped
//   live      otherwise
//
// The probe age uses the processor's emitted_at against this host's clock: hosts are NTP synced; a skew of a second
// or two is well inside the 15 s threshold.

import type { PipelineState } from '@eventpulse/realtime-protocol';
import type { AggregateIn } from './series-store.js';

export const WATERMARK_ACTIVE_MS = 5 * 60_000;

export interface PipelineStatusConfig {
  staleMs: number;
  lagMax: number;
}

export interface PipelineSnapshot {
  pipeline: PipelineState;
  watermark_ms: number | null;
  last_probe_at: number | null;
  last_record_at: number | null;
  lag: number;
}

export class PipelineStatus {
  private lastProbeAt: number | null = null;
  private lastRecordAt: number | null = null;
  private readonly watermarks = new Map<number, { wm: number; emittedAt: number }>();
  private lag = 0;
  private warm = false;

  constructor(
    private readonly cfg: PipelineStatusConfig,
    private readonly now: () => number = Date.now,
  ) {}

  /** Every decoded aggregates.out record, reserved tenants included. */
  onRecord(r: AggregateIn, isProbe: boolean): void {
    if (isProbe) {
      if (this.lastProbeAt === null || r.emitted_at > this.lastProbeAt) this.lastProbeAt = r.emitted_at;
    } else if (this.lastRecordAt === null || r.emitted_at > this.lastRecordAt) this.lastRecordAt = r.emitted_at;
    if (r.watermark_ms !== null) {
      const w = this.watermarks.get(r.src_partition);
      if (w === undefined) this.watermarks.set(r.src_partition, { wm: r.watermark_ms, emittedAt: r.emitted_at });
      else {
        if (r.watermark_ms > w.wm) w.wm = r.watermark_ms;
        if (r.emitted_at > w.emittedAt) w.emittedAt = r.emitted_at;
      }
    }
  }

  setConsumer(lag: number, warm: boolean): void {
    this.lag = lag;
    this.warm = warm;
  }

  get state(): PipelineState {
    if (!this.warm || this.lag >= this.cfg.lagMax) return 'lagging';
    if (this.lastProbeAt === null) return 'unknown';
    if (this.now() - this.lastProbeAt > this.cfg.staleMs) return 'stalled';
    return 'live';
  }

  /** Seconds since the newest probe aggregate; null when none seen. */
  probeAgeS(): number | null {
    return this.lastProbeAt === null ? null : Math.max(0, (this.now() - this.lastProbeAt) / 1000);
  }

  /** Seconds since the newest tenant aggregate; null when none seen. */
  dataAgeS(): number | null {
    return this.lastRecordAt === null ? null : Math.max(0, (this.now() - this.lastRecordAt) / 1000);
  }

  /** min over active source partitions of the newest watermark; null when no partition is active. */
  watermark(): number | null {
    const since = this.now() - WATERMARK_ACTIVE_MS;
    let min: number | null = null;
    for (const w of this.watermarks.values()) if (w.emittedAt >= since && (min === null || w.wm < min)) min = w.wm;
    return min;
  }

  snapshot(): PipelineSnapshot {
    return {
      pipeline: this.state,
      watermark_ms: this.watermark(),
      last_probe_at: this.lastProbeAt,
      last_record_at: this.lastRecordAt,
      lag: this.lag,
    };
  }
}
