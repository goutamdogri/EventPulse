// The generator of tools/agg-flood (pure: no Kafka here, see cli.ts).
//
// Records are shaped like the processor's aggregates.out (same Avro schema, same key) for tenants
// `synthetic-0..N-1`, types `t0..`, the W newest 1-minute windows (they roll with the clock, so the gateway keeps them
// in retention). Keys are visited round-robin and the version grows with every record, so every record is a real
// change of its cell (the gateway applies a record only above the version it holds). The value fields move too:
// count grows, sum is a float, so `avg` has decimals to round.

export const SYNTHETIC_PREFIX = 'synthetic-';
export const SYNTHETIC_TOPIC = 'aggregates.synthetic';
const M = 60_000;

export interface FloodOptions {
  /** records a second (steady) */
  rate: number;
  tenants: number;
  types: number;
  /** newest 1-minute windows written to (1 = only the current minute) */
  windows: number;
  /** seconds after the start at which the spike begins; none when undefined */
  spikeAtS?: number;
  /** rate multiplier during the spike */
  spikeX: number;
  spikeForS: number;
}

/** The target rate at `tS` seconds after the start. */
export function rateAt(o: FloodOptions, tS: number): number {
  const spiking = o.spikeAtS !== undefined && tS >= o.spikeAtS && tS < o.spikeAtS + o.spikeForS;
  return o.rate * (spiking ? o.spikeX : 1);
}

export interface FloodRecord {
  tenant_id: string;
  type: string;
  window: '1m';
  window_start: number;
  window_end: number;
  cnt: number;
  value_cnt: number;
  sum_value: number;
  min_value: number;
  max_value: number;
  version: number;
  emitted_at: number;
}

const esc = (s: string) => s.replace(/\\/g, '\\\\').replace(/\|/g, '\\|');
/** The processor's key: tenant|type|window|start|src_partition (packages/windowing keyString). */
export const recordKey = (r: FloodRecord) => `${esc(r.tenant_id)}|${esc(r.type)}|${r.window}|${r.window_start}|0`;

export class Generator {
  private i = 0;
  /** Starts above any version a previous run left in the topic (the gateway would drop lower ones as stale). */
  private version: number;

  private readonly o: Pick<FloodOptions, 'tenants' | 'types' | 'windows'>;

  constructor(o: Pick<FloodOptions, 'tenants' | 'types' | 'windows'>, startVersion = Date.now() * 1000) {
    this.o = o;
    this.version = startVersion;
  }

  /** Distinct cells written to. */
  get cells(): number {
    return this.o.tenants * this.o.types * this.o.windows;
  }

  /** Every (tenant, type) of the `windows` newest minutes once, oldest first: the state at its retained size at once. */
  *backfill(nowMs: number, windows: number): IterableIterator<FloodRecord> {
    const cur = nowMs - (nowMs % M);
    for (let w = windows - 1; w >= 0; w--)
      for (let t = 0; t < this.o.tenants; t++)
        for (let y = 0; y < this.o.types; y++) {
          this.version += 2;
          yield { tenant_id: `${SYNTHETIC_PREFIX}${t}`, type: `t${y}`, window: '1m', window_start: cur - w * M, window_end: cur - w * M + M, cnt: 1, value_cnt: 1, sum_value: 1.5, min_value: 1.5, max_value: 1.5, version: this.version, emitted_at: nowMs };
        }
  }

  next(nowMs: number): FloodRecord {
    const n = this.i++;
    const tenant = n % this.o.tenants;
    const type = Math.floor(n / this.o.tenants) % this.o.types;
    const w = Math.floor(n / (this.o.tenants * this.o.types)) % this.o.windows;
    const start = nowMs - (nowMs % M) - w * M;
    this.version += 2;
    const cnt = 1 + Math.floor(n / this.cells);
    const sum = cnt * 1.37 + (n % 7) / 3;
    return {
      tenant_id: `${SYNTHETIC_PREFIX}${tenant}`,
      type: `t${type}`,
      window: '1m',
      window_start: start,
      window_end: start + M,
      cnt,
      value_cnt: cnt,
      sum_value: sum,
      min_value: 0.5,
      max_value: 3.5,
      version: this.version,
      emitted_at: nowMs,
    };
  }
}

/** "50000/s", "50000", "5k/s", "1.5k" -> records a second */
export function parseRate(s: string): number {
  const m = /^(\d+(?:\.\d+)?)(k)?(?:\/s)?$/i.exec(s.trim());
  if (!m) throw new Error(`--rate: expected N/s (e.g. 50000/s or 5k/s), got "${s}"`);
  const v = Number(m[1]) * (m[2] ? 1000 : 1);
  if (!(v > 0)) throw new Error(`--rate must be > 0, got "${s}"`);
  return v;
}

/** "60s", "60", "2m", "1h" -> seconds */
export function parseDuration(s: string, name: string): number {
  const m = /^(\d+(?:\.\d+)?)(ms|s|m|h)?$/.exec(s.trim());
  if (!m) throw new Error(`${name}: expected a duration such as 60s, 2m or 1h, got "${s}"`);
  const k = { ms: 0.001, s: 1, m: 60, h: 3600 }[(m[2] ?? 's') as 'ms' | 's' | 'm' | 'h'];
  return Number(m[1]) * k;
}
