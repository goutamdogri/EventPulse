// The canary (Stage 7 step 4a, S7-F9): "zero acknowledged events lost", tested continuously. Every interval it sends
// one event (x-ep-trace: 1, so its path is a trace too) for the canary tenant; an acknowledged one (202) is remembered
// and looked for in ClickHouse until it is there (verified: its visibility time is observed) or the grace period has
// passed (LOST: the AcknowledgedEventLost page). It never deletes anything. The send and the lookup are injected, so
// the bookkeeping is unit tested without a pipeline.
import { randomUUID } from 'node:crypto';
import { Counter, Gauge, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export interface CanaryMetrics {
  sent: Counter<string>;
  acked: Counter<string>;
  rejected: Counter<string>;
  verified: Counter<string>;
  lost: Counter<string>;
  visibility: Histogram<string>;
  pending: Gauge<string>;
  checkErrors: Counter<string>;
}

export function canaryMetrics(registers: Registry[]): CanaryMetrics {
  return {
    sent: new Counter({ name: 'ep_canary_sent_total', help: 'Canary events sent to ingest.', registers }),
    acked: new Counter({ name: 'ep_canary_acked_total', help: 'Canary events acknowledged (202): from here on they must never be lost.', registers }),
    rejected: new Counter({ name: 'ep_canary_rejected_total', help: 'Canary events not acknowledged, by HTTP status or error (an availability problem, not a loss).', labelNames: ['reason'], registers }),
    verified: new Counter({ name: 'ep_canary_verified_total', help: 'Acknowledged canary events found in ClickHouse.', registers }),
    lost: new Counter({ name: 'ep_canary_lost_total', help: 'Acknowledged canary events NOT found in ClickHouse within CANARY_GRACE_MS: AcknowledgedEventLost pages.', registers }),
    visibility: new Histogram({ name: 'ep_canary_visibility_seconds', help: 'Acknowledged -> found in ClickHouse events_raw (resolution: the check interval).', buckets: [1, 2, 3, 5, 7.5, 10, 15, 20, 30, 45, 60], registers }),
    pending: new Gauge({ name: 'ep_canary_pending', help: 'Acknowledged canary events not verified yet.', registers }),
    checkErrors: new Counter({ name: 'ep_canary_check_errors_total', help: 'ClickHouse lookups that failed (the events stay pending; past the grace they count as lost only once a lookup succeeds).', registers }),
  };
}

export interface SendResult {
  status?: number;
  error?: string;
}

export interface CanaryDeps {
  send: (eventId: string, occurredAt: string) => Promise<SendResult>;
  /** the ids of `ids` present in ClickHouse; throws when the lookup fails */
  lookup: (ids: string[]) => Promise<Set<string>>;
  now: () => number;
  metrics: CanaryMetrics;
  graceMs: number;
  maxPending: number;
  onLost?: (eventId: string, ackedAt: number) => void;
}

export class Canary {
  /** acknowledged, not verified yet: event id -> acknowledged at (ms) */
  readonly pending = new Map<string, number>();
  private readonly d: CanaryDeps;

  constructor(d: CanaryDeps) {
    this.d = d;
  }

  /** One event. Skipped (not sent) while too many are pending: the verifier is behind, sending more would only grow memory. */
  async sendOne(): Promise<'acked' | 'rejected' | 'skipped'> {
    if (this.pending.size >= this.d.maxPending) return 'skipped';
    const id = randomUUID();
    this.d.metrics.sent.inc();
    const r = await this.d.send(id, new Date(this.d.now()).toISOString());
    if (r.status === 202) {
      this.pending.set(id, this.d.now());
      this.d.metrics.acked.inc();
      this.d.metrics.pending.set(this.pending.size);
      return 'acked';
    }
    this.d.metrics.rejected.labels(r.error ?? String(r.status ?? 'unknown')).inc();
    return 'rejected';
  }

  /**
   * One verification round: found -> verified (visibility observed); not found and older than the grace -> lost. A
   * failed lookup decides nothing (no event is declared lost because ClickHouse did not answer).
   */
  async verify(): Promise<{ verified: number; lost: number }> {
    if (this.pending.size === 0) return { verified: 0, lost: 0 };
    const ids = [...this.pending.keys()];
    let found: Set<string>;
    try {
      found = await this.d.lookup(ids);
    } catch {
      this.d.metrics.checkErrors.inc();
      return { verified: 0, lost: 0 };
    }
    const now = this.d.now();
    let verified = 0;
    let lost = 0;
    for (const id of ids) {
      const at = this.pending.get(id)!;
      if (found.has(id)) {
        this.pending.delete(id);
        this.d.metrics.verified.inc();
        this.d.metrics.visibility.observe(Math.max(0, now - at) / 1000);
        verified++;
      } else if (now - at > this.d.graceMs) {
        this.pending.delete(id);
        this.d.metrics.lost.inc();
        this.d.onLost?.(id, at);
        lost++;
      }
    }
    this.d.metrics.pending.set(this.pending.size);
    return { verified, lost };
  }
}

/** The ClickHouse lookup: which of these canary event ids are in events_raw (a read-only user, HTTP interface). */
export function clickhouseLookup(o: { url: string; user: string; password: string; db: string; tenant: string; timeoutMs?: number }) {
  return async (ids: string[]): Promise<Set<string>> => {
    const list = ids.filter((i) => /^[0-9a-f-]{36}$/.test(i)).map((i) => `'${i}'`).join(',');
    const sql = `SELECT toString(event_id) FROM ${o.db}.events_raw WHERE tenant_id = {tenant:String} AND event_id IN (${list}) FORMAT TabSeparated`;
    const u = new URL(`${o.url}/`);
    u.searchParams.set('param_tenant', o.tenant);
    const r = await fetch(u, {
      method: 'POST',
      body: sql,
      headers: { 'X-ClickHouse-User': o.user, 'X-ClickHouse-Key': o.password },
      signal: AbortSignal.timeout(o.timeoutMs ?? 5_000),
    });
    if (!r.ok) throw new Error(`clickhouse ${r.status}: ${(await r.text()).slice(0, 200)}`);
    return new Set((await r.text()).split('\n').map((s) => s.trim()).filter(Boolean));
  };
}

/** The ingest send: one event for the canary tenant, traced end to end. */
export function ingestSend(o: { url: string; apiKey: string; timeoutMs?: number }) {
  return async (eventId: string, occurredAt: string): Promise<SendResult> => {
    try {
      const r = await fetch(`${o.url}/v1/events`, {
        method: 'POST',
        headers: { authorization: `Bearer ${o.apiKey}`, 'content-type': 'application/json', 'x-ep-trace': '1' },
        body: JSON.stringify({ event_id: eventId, type: 'canary.heartbeat', occurred_at: occurredAt, schema_version: 1, payload: { canary: true } }),
        signal: AbortSignal.timeout(o.timeoutMs ?? 10_000),
      });
      await r.arrayBuffer();
      return { status: r.status };
    } catch (e) {
      return { error: (e as Error).name === 'TimeoutError' ? 'timeout' : 'network' };
    }
  };
}
