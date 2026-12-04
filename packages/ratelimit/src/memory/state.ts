// A tiny expiring map for the in-memory limiters (the twin of PEXPIRE): entries past their expiry read as absent and
// are swept every `sweepEvery` writes, and the map never holds more than maxKeys (oldest inserted dropped first).
export class ExpiringMap<V> {
  private readonly m = new Map<string, { v: V; exp: number }>();
  private writes = 0;
  constructor(
    private readonly maxKeys = 100_000,
    private readonly sweepEvery = 1_000,
  ) {}

  get(k: string, now: number): V | undefined {
    const e = this.m.get(k);
    if (!e) return undefined;
    if (now >= e.exp) {
      this.m.delete(k);
      return undefined;
    }
    return e.v;
  }

  /** exp undefined = keep the entry's current expiry (SET ... KEEPTTL / INCRBY on an existing key). */
  set(k: string, v: V, exp: number | undefined, now: number) {
    const old = this.m.get(k);
    this.m.delete(k);
    this.m.set(k, { v, exp: exp ?? old?.exp ?? Infinity });
    if (++this.writes % this.sweepEvery === 0) this.sweep(now);
    while (this.m.size > this.maxKeys) this.m.delete(this.m.keys().next().value as string);
  }

  sweep(now: number) {
    for (const [k, e] of this.m) if (now >= e.exp) this.m.delete(k);
  }

  get size() {
    return this.m.size;
  }

  clear() {
    this.m.clear();
  }
}
