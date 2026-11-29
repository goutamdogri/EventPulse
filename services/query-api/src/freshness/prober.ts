// Active freshness prober (S4-F8). FRESHNESS = the time from the API accepting an event (received_at; measured here
// from just before the POST, so it slightly over-states) to the moment it is COUNTED in a queryable result.
//
// Every PROBE_INTERVAL_MS, as the reserved tenant __probe:
//   1. baseline: the marker minute's count per path (so other probes, restarts and duplicates cannot fake a hit)
//   2. POST /v1/events to ingest-api: type freshness_marker, occurred_at = now, payload.value = a monotonic sequence
//   3. poll every PROBE_POLL_MS, through the same QueryRepository the API uses, until each path shows it:
//        processor  Path B agg_1m FINAL count of the minute > baseline (the processor's early / final emission)
//        mv         Path A agg_1m_mv_target count of the minute > baseline (raw sink insert -> materialized view)
//        raw        the marker's event_id in events_raw FINAL
//      -> ep_freshness_seconds{path}; not visible within PROBE_TIMEOUT_MS -> ep_freshness_probe_timeouts_total{path}
// Rounds run one at a time (a slow round delays the next, never overlaps it). The last PROBE_SAMPLES per path feed
// GET /v1/freshness (p50 / p99).

import { randomUUID } from 'node:crypto';
import { Inject, Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { PROBE_TENANT } from '@eventpulse/tenant-auth';
import { windowSpec } from '@eventpulse/windowing';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { FRESHNESS_PATHS, QueryMetrics } from '../observability/metrics.js';
import type { FreshnessPath } from '../observability/metrics.js';
import { QueryRepository } from '../query/repository.js';

export const MARKER_TYPE = 'freshness_marker';
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export function quantile(sorted: readonly number[], q: number): number | null {
  if (sorted.length === 0) return null;
  const i = Math.min(sorted.length - 1, Math.max(0, Math.ceil(q * sorted.length) - 1)); // nearest rank
  return sorted[i];
}

export interface PathSummary {
  samples: number;
  p50_s: number | null;
  p99_s: number | null;
  max_s: number | null;
  last_s: number | null;
  timeouts: number;
}

@Injectable()
export class FreshnessProber implements OnModuleInit, OnModuleDestroy {
  private readonly samples: Record<FreshnessPath, number[]> = { processor: [], mv: [], raw: [] };
  private readonly last: Record<FreshnessPath, number | null> = { processor: null, mv: null, raw: null };
  private readonly timeouts: Record<FreshnessPath, number> = { processor: 0, mv: 0, raw: 0 };
  private seq = 0;
  private running = false;
  private loop?: Promise<void>;
  rounds = 0;
  lastRoundAt: string | null = null;
  lastError: string | null = null;

  constructor(
    @Inject(CONFIG) private readonly cfg: Pick<AppConfig, 'probe'>,
    private readonly repo: QueryRepository,
    private readonly m: QueryMetrics,
  ) {}

  onModuleInit() {
    if (this.cfg.probe.enabled) this.start();
  }

  async onModuleDestroy() {
    this.running = false;
    await this.loop;
  }

  start() {
    if (this.running) return;
    this.running = true;
    this.loop = (async () => {
      while (this.running) {
        const t0 = Date.now();
        await this.round().catch((e) => {
          this.lastError = (e as Error).message;
          this.m.probeErrors.labels('round').inc();
        });
        const wait = this.cfg.probe.intervalMs - (Date.now() - t0);
        for (let left = wait; left > 0 && this.running; left -= 200) await sleep(Math.min(200, left));
      }
    })();
  }

  private async minuteCount(source: 'processor' | 'mv', minute: number): Promise<number> {
    const r = await this.repo.aggregates(PROBE_TENANT, { window: windowSpec('1m'), source, from: minute, to: minute + 60_000, requested: { from: minute, to: minute + 60_000 }, types: [MARKER_TYPE], finalOnly: false });
    return r.rows.reduce((s, x) => s + x.cnt, 0);
  }

  /** One probe: baseline, send, poll every path until visible or timed out. */
  async round(): Promise<Record<FreshnessPath, number | null>> {
    const p = this.cfg.probe;
    const occurredAt = Date.now();
    const minute = Math.floor(occurredAt / 60_000) * 60_000;
    const [baseB, baseA] = await Promise.all([this.minuteCount('processor', minute), this.minuteCount('mv', minute)]);
    const eventId = randomUUID();
    const value = ++this.seq;
    const t0 = Date.now();
    const res = await fetch(`${p.ingestUrl}/v1/events`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${p.apiKey}` },
      body: JSON.stringify({ event_id: eventId, type: MARKER_TYPE, occurred_at: new Date(occurredAt).toISOString(), schema_version: 1, payload: { value } }),
    }).catch((e: Error) => e);
    if (res instanceof Error || res.status !== 202) {
      this.m.probeErrors.labels('ingest').inc();
      this.lastError = res instanceof Error ? res.message : `ingest-api answered ${res.status}`;
      return { processor: null, mv: null, raw: null };
    }
    const seen: Record<FreshnessPath, number | null> = { processor: null, mv: null, raw: null };
    const check: Record<FreshnessPath, () => Promise<boolean>> = {
      processor: async () => (await this.minuteCount('processor', minute)) > baseB,
      mv: async () => (await this.minuteCount('mv', minute)) > baseA,
      raw: async () => (await this.repo.event(PROBE_TENANT, eventId)).rows.length > 0,
    };
    const deadline = t0 + p.timeoutMs;
    while (Date.now() < deadline && FRESHNESS_PATHS.some((x) => seen[x] === null)) {
      await Promise.all(
        FRESHNESS_PATHS.filter((x) => seen[x] === null).map(async (x) => {
          try {
            if (await check[x]()) seen[x] = (Date.now() - t0) / 1000;
          } catch {
            this.m.probeErrors.labels(`query_${x}`).inc();
          }
        }),
      );
      if (FRESHNESS_PATHS.some((x) => seen[x] === null)) await sleep(p.pollMs);
    }
    for (const x of FRESHNESS_PATHS) {
      if (seen[x] === null) {
        this.timeouts[x]++;
        this.m.probeTimeouts.labels(x).inc();
        continue;
      }
      this.m.freshness.labels(x).observe(seen[x]!);
      const s = this.samples[x];
      s.push(seen[x]!);
      if (s.length > p.samples) s.shift();
      this.last[x] = seen[x];
    }
    this.rounds++;
    this.lastRoundAt = new Date().toISOString();
    this.lastError = null;
    return seen;
  }

  summary() {
    const paths = Object.fromEntries(
      FRESHNESS_PATHS.map((x) => {
        const sorted = [...this.samples[x]].sort((a, b) => a - b);
        const s: PathSummary = { samples: sorted.length, p50_s: quantile(sorted, 0.5), p99_s: quantile(sorted, 0.99), max_s: sorted.at(-1) ?? null, last_s: this.last[x], timeouts: this.timeouts[x] };
        return [x, s];
      }),
    ) as Record<FreshnessPath, PathSummary>;
    return {
      definition: 'seconds from a marker event accepted by ingest-api (tenant __probe) to the moment it is counted in a queryable result',
      enabled: this.cfg.probe.enabled,
      interval_ms: this.cfg.probe.intervalMs,
      rounds: this.rounds,
      last_round_at: this.lastRoundAt,
      last_error: this.lastError,
      paths,
    };
  }
}
