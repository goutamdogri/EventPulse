import type { WireUsage } from '@eventpulse/realtime-protocol';

// Mock mode's demo tenants and the scripted "noisy tenant" scene (dashboard plan step 6): a 4-minute loop that starts
// 45 s before the page loaded (as if `make demo SCENARIO=noisy` had just started, so the scene comes 15 s after
// opening), repeated. The gateway's usage channel, GET /v1/usage and the demo_marker events all read this script:
//
//   0:00  steady   demo-noisy sends about 40 events/s (its limit is 50/s)
//   1:00  noisy    it sends about 1,000/s: 50 accepted, the rest rate limited (429) - the whole 120 s usage window
//   3:00  after    back to steady; 3:20-3:22 the gateway cannot read usage (null, drawn as a gap)
//
// demo-acme is the main mock tenant (the gateway's own synthetic traffic); demo-globex is steady.

export const MOCK_TENANT_KEYS: Readonly<Record<string, string>> = {
  'mock-key': 'demo-acme',
  'mock-noisy': 'demo-noisy',
  'mock-globex': 'demo-globex',
};

/** In the browser's mock mode any key works: one that names a demo tenant is that tenant, the rest are demo-acme. */
export function mockTenantOf(key: string): string {
  const known = MOCK_TENANT_KEYS[key];
  if (known) return known;
  if (/noisy/i.test(key)) return 'demo-noisy';
  if (/globex/i.test(key)) return 'demo-globex';
  return 'demo-acme';
}

export const CYCLE_S = 240;
export const NOISY_LIMIT = 50;
export const PHASES = [
  { phase: 'steady', at: 0 },
  { phase: 'noisy', at: 60 },
  { phase: 'after', at: 180 },
] as const;
/** seconds of the cycle with no usage reading (Redis unreachable, and the first second after it) */
const UNREADABLE = [200, 201, 202];

/** when the scripted demo began (tests set it) */
let t0 = Math.floor(Date.now() / 1000) * 1000 - 45_000;
export const scriptStart = () => t0;
export function setScriptStart(ms: number): void {
  t0 = ms;
}

const cycleStart = (ms: number) => t0 + Math.floor((ms - t0) / (CYCLE_S * 1000)) * CYCLE_S * 1000;
/** 0..1, fixed per second and tenant */
const jitter = (ts: number, salt: number) => {
  const x = Math.sin(ts / 1000 + salt * 97.13) * 43_758.5453;
  return x - Math.floor(x);
};

export function phaseAt(ms: number): (typeof PHASES)[number]['phase'] {
  if (ms < t0) return 'steady'; // before the demo
  const s = (ms - cycleStart(ms)) / 1000;
  let cur: (typeof PHASES)[number]['phase'] = 'steady';
  for (const p of PHASES) if (s >= p.at) cur = p.phase;
  return cur;
}

/** One second of a scripted tenant (demo-noisy, demo-globex); undefined for a tenant without a script. */
export function scriptedSecond(tenant: string, ts: number): WireUsage | undefined {
  const base = { key: String(ts), ts };
  if (tenant === 'demo-globex') {
    return { ...base, accepted: Math.round(110 + 20 * jitter(ts, 2)), rate_limited: 0, payload_rejected: 0 };
  }
  if (tenant !== 'demo-noisy') return undefined;
  const s = Math.round((ts - cycleStart(ts)) / 1000);
  if (ts >= t0 && UNREADABLE.includes(s))
    return { ...base, accepted: null, rate_limited: null, payload_rejected: null };
  const offered = phaseAt(ts) === 'noisy' ? 940 + 120 * jitter(ts, 1) : 34 + 12 * jitter(ts, 1);
  const accepted = Math.min(NOISY_LIMIT, Math.round(offered));
  return {
    ...base,
    accepted,
    rate_limited: Math.round(offered) - accepted,
    payload_rejected: s % 17 === 0 ? 1 : 0,
  };
}

/** The demo_marker events in [from, to): one per phase change, written to every demo tenant (as tools/demo does). */
export function markersIn(from: number, to: number): { at: number; phase: string }[] {
  const out: { at: number; phase: string }[] = [];
  for (let c = cycleStart(Math.max(from, t0)); c < to; c += CYCLE_S * 1000)
    for (const p of PHASES) {
      const at = c + p.at * 1000;
      if (at >= from && at < to) out.push({ at, phase: p.phase });
    }
  return out;
}

/** A day's totals for GET /v1/usage: demo-noisy's script over the day so far; others a steady rate. */
export function dayTotals(tenant: string, dayStart: number, until: number) {
  const secs = Math.max(0, Math.min(until, dayStart + 86_400_000) - dayStart) / 1000;
  if (tenant === 'demo-noisy') {
    const noisyShare = (PHASES[2].at - PHASES[1].at) / CYCLE_S;
    return {
      accepted: Math.round(secs * (noisyShare * NOISY_LIMIT + (1 - noisyShare) * 40)),
      rate_limited: Math.round(secs * noisyShare * 950),
      payload_rejected: Math.round(secs / 17),
    };
  }
  const rate = tenant === 'demo-globex' ? 120 : 180;
  return { accepted: Math.round(secs * rate), rate_limited: 0, payload_rejected: Math.round(secs / 600) };
}
