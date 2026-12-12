// End-to-end freshness for `status` frames (plan step 6.2): the query-api prober's p50 / p99 of the processor path
// (the path that feeds aggregates.out), fetched from GET /v1/freshness every GW_FRESHNESS_POLL_MS (10 s) with
// GW_QUERY_API_KEY and cached. Never a stale number presented as current: a failed fetch, or a cached value older
// than 3 polls, is null. No key configured = always null.

export interface Freshness {
  p50_s: number | null;
  p99_s: number | null;
}

export interface FreshnessConfig {
  url: string;
  key: string | undefined;
  pollMs: number;
  timeoutMs: number;
}

export type FetchResult = 'ok' | 'error' | 'disabled';

export class FreshnessClient {
  private value: Freshness | null = null;
  private at = 0;
  private timer?: NodeJS.Timeout;

  constructor(
    private readonly cfg: FreshnessConfig,
    private readonly hooks: { onFetch?: (r: FetchResult) => void } = {},
    private readonly now: () => number = Date.now,
    private readonly fetchFn: typeof fetch = fetch,
  ) {}

  get enabled(): boolean {
    return !!this.cfg.key;
  }

  start(): void {
    if (!this.enabled) return;
    void this.poll();
    this.timer = setInterval(() => void this.poll(), this.cfg.pollMs);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
  }

  /** The cached value while it is recent, else null. */
  current(): Freshness | null {
    if (!this.value || this.now() - this.at > 3 * this.cfg.pollMs) return null;
    return this.value;
  }

  async poll(): Promise<FetchResult> {
    if (!this.enabled) return 'disabled';
    let r: FetchResult = 'error';
    try {
      const res = await this.fetchFn(`${this.cfg.url.replace(/\/$/, '')}/v1/freshness`, {
        headers: { authorization: `Bearer ${this.cfg.key}` },
        signal: AbortSignal.timeout(this.cfg.timeoutMs),
      });
      if (res.ok) {
        const body = (await res.json()) as { enabled?: boolean; paths?: { processor?: { p50_s?: unknown; p99_s?: unknown } } };
        const p = body.paths?.processor;
        if (body.enabled !== false && p) {
          this.value = { p50_s: num(p.p50_s), p99_s: num(p.p99_s) };
          this.at = this.now();
          r = 'ok';
        }
      }
    } catch {
      /* r stays error: the cached value ages out */
    }
    if (r === 'error') this.value = null;
    this.hooks.onFetch?.(r);
    return r;
  }
}

const num = (v: unknown): number | null => (typeof v === 'number' && Number.isFinite(v) ? v : null);
