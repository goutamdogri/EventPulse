// The gateway's live ingest usage (plan step 10.2): per tenant, one sample per second of what ingest-api accepted,
// rate limited (429) and refused for its payload, for the `usage` channel. Pure: no I/O; the usage poller
// (source/usage.ts) feeds it once per second with the tenant's daily counters (usage:{tenant}:<yyyymmdd>, written by
// ingest-api every 100 ms), the subscription index listens.
//
// A sample is the difference between two reads, attributed to the second of the later read:
//   first read of a tenant      baseline only, no sample (nothing to compare with)
//   day changed (UTC)           the counters restarted at 0 with the new key: the sample is the new day's counts
//   a counter went down         the key was reset or expired: that counter's current value
//   read failed (Redis down)    a sample with null counts (never 0: "unknown" is not "nothing happened"), and the
//                               baseline is dropped, so the first good read after it is null too
// A late poll (event loop lag) folds more than one second into one sample: the sum is right, its spread is not.
// Samples older than the window are removed (and listeners told, so clients drop them too).

import type { WireUsage } from '@eventpulse/realtime-protocol';

/** One read of usage:{tenant}:<day> (packages/ratelimit field names). */
export interface UsageRead {
  allowed: number;
  denied: number;
  payload: number;
}

/** One tenant's change, for the subscription index. */
export interface UsageChange {
  tenant: string;
  /** the new second, if any */
  sample: WireUsage | null;
  /** keys of seconds that left the window */
  removed: string[];
}

interface TenantUsage {
  day: string | null;
  last: UsageRead | null;
  /** key -> sample, oldest first (insertion order = time order) */
  samples: Map<string, WireUsage>;
  /** a read happened before (a missing baseline then means an outage, not a first read) */
  seen: boolean;
}

const nulls = (sec: number): WireUsage => ({ key: String(sec), ts: sec, accepted: null, rate_limited: null, payload_rejected: null });
const delta = (now: number, before: number) => (now >= before ? now - before : now);

export class UsageStore {
  private readonly data = new Map<string, TenantUsage>();
  private readonly listeners: ((c: UsageChange) => void)[] = [];

  /** windowS: seconds kept for snapshots (GW_USAGE_WINDOW_S). */
  constructor(readonly windowS = 120) {}

  onChange(fn: (c: UsageChange) => void): void {
    this.listeners.push(fn);
  }

  /**
   * One poll of one tenant. secMs: the start of the second of the read (epoch ms, a multiple of 1000); day: the UTC day
   * of the counters read (yyyymmdd); read: the counters, or null when they could not be read.
   */
  record(tenant: string, secMs: number, day: string, read: UsageRead | null): void {
    let t = this.data.get(tenant);
    if (!t) this.data.set(tenant, (t = { day: null, last: null, samples: new Map(), seen: false }));
    let sample: WireUsage | null = null;
    if (!read) {
      sample = nulls(secMs);
      t.last = null;
      t.day = null;
    } else if (!t.last) {
      if (t.seen) sample = nulls(secMs);
      t.last = read;
      t.day = day;
    } else {
      const base = t.day === day ? t.last : { allowed: 0, denied: 0, payload: 0 };
      sample = { key: String(secMs), ts: secMs, accepted: delta(read.allowed, base.allowed), rate_limited: delta(read.denied, base.denied), payload_rejected: delta(read.payload, base.payload) };
      t.last = read;
      t.day = day;
    }
    t.seen = true;
    if (sample) {
      // a second read twice (two polls in one second): the later one replaces it, its counts added
      const prev = t.samples.get(sample.key);
      if (prev && prev.accepted !== null && sample.accepted !== null) {
        sample.accepted += prev.accepted;
        sample.rate_limited! += prev.rate_limited!;
        sample.payload_rejected! += prev.payload_rejected!;
      }
      t.samples.delete(sample.key);
      t.samples.set(sample.key, sample);
    }
    const removed: string[] = [];
    const oldest = secMs - (this.windowS - 1) * 1000;
    for (const [k, s] of t.samples) {
      if (s.ts >= oldest) break;
      t.samples.delete(k);
      removed.push(k);
    }
    if (!sample && removed.length === 0) return;
    for (const fn of this.listeners) fn({ tenant, sample, removed });
  }

  /** The tenant's samples of the window, oldest first. */
  snapshot(tenant: string): WireUsage[] {
    return [...(this.data.get(tenant)?.samples.values() ?? [])];
  }

  /** The tenant has no usage subscriber left: its state goes (a new subscriber starts from a new baseline). */
  forget(tenant: string): void {
    this.data.delete(tenant);
  }

  tenants(): IterableIterator<string> {
    return this.data.keys();
  }

  get size(): number {
    return this.data.size;
  }
}
