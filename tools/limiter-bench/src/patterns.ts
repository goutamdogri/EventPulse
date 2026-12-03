// Deterministic traffic patterns (seeded): when each tenant sends, as offsets in ms from the start of the run.
//
//   steady    every tenant offers factor x rate, evenly spaced with a little jitter
//   bursty    square wave: 1 s on at 2 x factor x rate, 1 s off (same mean as steady)
//   boundary  per 1 s window: `rate` requests in its last ms and `rate` in the first ms of the next (the 2x case)
//   zipf      Poisson arrivals; tenant i offers a share ~ 1 / (i + 1)^1.1 of tenants x factor x rate (hot tenants)

export const PATTERNS = ['steady', 'bursty', 'boundary', 'zipf'] as const;
export type Pattern = (typeof PATTERNS)[number];

export interface Arrival {
  at: number;
  tenant: number;
}

export interface PatternOptions {
  pattern: Pattern;
  tenants: number;
  durationMs: number;
  /** The limit (requests per second) of every tenant. */
  ratePerS: number;
  /** Offered load as a multiple of the limit (default 2: half of it should be refused). */
  factor: number;
  seed: number;
}

/** mulberry32 */
export function prng(seed: number): () => number {
  let s = seed | 0;
  return () => {
    s = (s + 0x6d2b79f5) | 0;
    let t = Math.imul(s ^ (s >>> 15), 1 | s);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function evenly(out: Arrival[], tenant: number, from: number, to: number, perS: number, r: () => number) {
  if (perS <= 0) return;
  const gap = 1_000 / perS;
  for (let t = from + r() * gap; t < to; t += gap) out.push({ at: Math.floor(t + (r() - 0.5) * gap * 0.2), tenant });
}

export function schedule(o: PatternOptions): Arrival[] {
  const r = prng(o.seed);
  const out: Arrival[] = [];
  const offered = o.ratePerS * o.factor;
  for (let tenant = 0; tenant < o.tenants; tenant++) {
    switch (o.pattern) {
      case 'steady':
        evenly(out, tenant, 0, o.durationMs, offered, r);
        break;
      case 'bursty':
        for (let s = 0; s < o.durationMs; s += 2_000) evenly(out, tenant, s, Math.min(s + 1_000, o.durationMs), offered * 2, r);
        break;
      case 'boundary':
        for (let w = 1_000; w < o.durationMs; w += 1_000) {
          for (let i = 0; i < o.ratePerS; i++) out.push({ at: w - 1, tenant }, { at: w + 1, tenant });
        }
        break;
      case 'zipf': {
        let norm = 0;
        for (let i = 0; i < o.tenants; i++) norm += 1 / Math.pow(i + 1, 1.1);
        const perS = (o.tenants * offered) / Math.pow(tenant + 1, 1.1) / norm;
        for (let t = -Math.log(1 - r()) * (1_000 / perS); t < o.durationMs; t += -Math.log(1 - r()) * (1_000 / perS)) out.push({ at: Math.floor(t), tenant });
        break;
      }
    }
  }
  return out.filter((a) => a.at >= 0 && a.at < o.durationMs).sort((a, b) => a.at - b.at || a.tenant - b.tenant);
}
