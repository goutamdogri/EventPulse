import { useId, useMemo } from 'react';

// The chart-recorder pen trace: EventPulse's one bold visual element. Given values it draws them; without, it draws
// an illustrative series (steady traffic, one sharp spike, back to steady), which is the stage's story. Illustrative
// traces are only used as brand art (the key screen, the logo); a view never shows a made-up series as data.

/** Deterministic PRNG (mulberry32): the same seed draws the same trace on every render and every machine. */
function prng(seed: number) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** Steady traffic with small jitter, a spike at `spikeAt` (0..1 of the width), then a short decay back to steady. */
export function illustrativeSeries(n: number, seed = 7, spikeAt = 0.62): number[] {
  const rnd = prng(seed);
  const out: number[] = [];
  let drift = 0;
  const spike = Math.round(n * spikeAt);
  for (let i = 0; i < n; i++) {
    drift = drift * 0.85 + (rnd() - 0.5) * 0.9;
    let v = 1 + 0.06 * Math.sin(i / 9) + 0.05 * drift;
    const d = i - spike;
    if (d >= 0 && d < 3) v += [3.4, 2.1, 0.8][d] ?? 0; // the spike: sharp rise
    else if (d >= 3 && d < 14) v += 0.5 * Math.exp(-(d - 3) / 3); // settles back
    out.push(v);
  }
  return out;
}

/** `zero`: scale from 0 (rates: the spike's height is honest) instead of from the series' minimum. */
export function tracePath(values: readonly number[], width: number, height: number, pad = 2, zero = false): string {
  if (values.length < 2) return '';
  const max = Math.max(...values);
  const min = zero ? 0 : Math.min(...values);
  const span = max - min || 1;
  const step = width / (values.length - 1);
  return values
    .map((v, i) => {
      const x = i * step;
      const y = pad + (height - 2 * pad) * (1 - (v - min) / span);
      return `${i === 0 ? 'M' : 'L'}${x.toFixed(1)} ${y.toFixed(1)}`;
    })
    .join(' ');
}

interface TraceProps {
  values?: readonly number[];
  /** points of the illustrative series when no values are given */
  points?: number;
  seed?: number;
  /** draw the line in once (the page's single orchestrated motion; off with reduced motion) */
  draw?: boolean;
  strokeWidth?: number;
  className?: string;
}

const W = 1000;
const H = 100;

export function Trace({ values, points = 160, seed, draw = false, strokeWidth = 1.75, className }: TraceProps) {
  const series = useMemo(() => values ?? illustrativeSeries(points, seed), [values, points, seed]);
  const d = useMemo(() => tracePath(series, W, H, 6, true), [series]);
  const clipId = useId();

  return (
    <svg
      viewBox={`0 0 ${W} ${H}`}
      preserveAspectRatio="none"
      aria-hidden="true"
      focusable="false"
      className={className}
    >
      {draw && (
        <defs>
          {/* the pen moves left to right: a clip that grows from the left edge reveals the line */}
          <clipPath id={clipId}>
            <rect width={W} height={H} className="origin-left motion-safe:animate-trace [transform-box:fill-box]" />
          </clipPath>
        </defs>
      )}
      <path
        d={d}
        fill="none"
        stroke="currentColor"
        strokeWidth={strokeWidth}
        strokeLinejoin="round"
        strokeLinecap="round"
        vectorEffect="non-scaling-stroke"
        clipPath={draw ? `url(#${clipId})` : undefined}
      />
    </svg>
  );
}

/** The logo mark: a short pen trace with one spike, the product's name drawn as a line. */
export function LogoMark({ className }: { className?: string }) {
  return (
    <svg viewBox="0 0 28 16" aria-hidden="true" focusable="false" className={className}>
      <path
        d="M1 11 H8 L10.5 9.5 L13 2 L15.5 14 L17.5 8.5 L19 11 H27"
        fill="none"
        stroke="currentColor"
        strokeWidth={2}
        strokeLinejoin="round"
        strokeLinecap="round"
      />
    </svg>
  );
}
