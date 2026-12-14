import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import type { BrowserContext, CDPSession, Page } from '@playwright/test';
import type { PerfSnapshot } from '../src/features/perf/perfMonitor';

// Shared by perf.spec.ts and soak.spec.ts: the target (the full stack through the edge, or the mock dev server), the
// key, the input (tools/agg-flood), CPU throttling and heap sampling through CDP, and the results on disk.
//
// Environment:
//   PERF_TARGET=stack|mock   stack (default): DASHBOARD_URL or the edge, synthetic tenants fed by agg-flood;
//                            mock: the mock dev server (make dashboard-mock) with ?mock=flood, no backend
//   EP_PERF_KEY              the tenant key; default: KEY_SYNTHETIC_0 from .run/demo/keys.env (stack) or mock-key
//   PERF_FLOOD=0             do not start agg-flood (it is already running)
//   PERF_RATE                agg-flood's base rate (default 2000/s)
//   PERF_CPU                 CPU throttling rates to run, comma list (default 4,6)
//   PERF_URL_EXTRA           added to the page's query, e.g. "&render=per-message" or "&cap=0" (experiment modes)
// The key is read here and put into the page's sessionStorage; it is never printed or written to the results.

const HERE = dirname(fileURLToPath(import.meta.url));
export const REPO = resolve(HERE, '../../..');
export const RESULTS = resolve(HERE, '../test-results/perf');

export const target = (): 'stack' | 'mock' => (process.env.PERF_TARGET === 'mock' ? 'mock' : 'stack');

export function tenantKey(): string {
  if (process.env.EP_PERF_KEY) return process.env.EP_PERF_KEY;
  if (target() === 'mock') return 'mock-key';
  const file = resolve(REPO, '.run/demo/keys.env');
  if (!existsSync(file)) throw new Error('no .run/demo/keys.env: run make demo-seed (or set EP_PERF_KEY)');
  const line = readFileSync(file, 'utf8')
    .split('\n')
    .find((l) => l.startsWith('KEY_SYNTHETIC_0='));
  if (!line) throw new Error('KEY_SYNTHETIC_0 missing in .run/demo/keys.env: run make demo-seed');
  return line.slice('KEY_SYNTHETIC_0='.length).trim();
}

/** An experiment mode is on (PERF_URL_EXTRA): its runs are recorded, not judged. */
export const experimentMode = (): string | null => {
  const q = new URLSearchParams((process.env.PERF_URL_EXTRA ?? '').replace(/^&/, ''));
  if (q.get('render') === 'per-message') return 'per-message';
  if (q.get('cap') === '0') return 'uncapped';
  return null;
};

export function cpuRates(): number[] {
  return (process.env.PERF_CPU ?? '4,6')
    .split(',')
    .map(Number)
    .filter((n) => Number.isFinite(n) && n >= 1);
}

/** The Overview with the overlay (and, on the mock, its flood toggle), signed in before the first script runs. */
export async function openOverview(
  context: BrowserContext,
  page: Page,
  extra = process.env.PERF_URL_EXTRA ?? '',
): Promise<void> {
  await context.addInitScript((key) => sessionStorage.setItem('ep.dashboard.apiKey', key), tenantKey());
  const q = `perf=1${target() === 'mock' ? '&mock=flood' : ''}${extra}`;
  await page.goto(`/?${q}#/overview`);
  await page.getByTestId('perf-overlay').waitFor();
  await page.getByTestId('connection-badge').getByText('Live').waitFor({ timeout: 30_000 });
}

export async function throttle(cdp: CDPSession, rate: number): Promise<void> {
  await cdp.send('Emulation.setCPUThrottlingRate', { rate });
}

export const readPerf = (page: Page) =>
  page.evaluate(() => (window as unknown as { __ep_perf: PerfSnapshot }).__ep_perf);

/** Collect one snapshot a second for `seconds`. */
export async function sample(page: Page, seconds: number, onSample?: (s: PerfSnapshot) => void) {
  const out: PerfSnapshot[] = [];
  for (let i = 0; i < seconds; i++) {
    await page.waitForTimeout(1_000);
    const s = await readPerf(page);
    out.push(s);
    onSample?.(s);
  }
  return out;
}

/** JS heap in MB after a forced garbage collection (CDP). */
export async function heapAfterGc(cdp: CDPSession): Promise<number> {
  await cdp.send('HeapProfiler.collectGarbage');
  const { usedSize } = await cdp.send('Runtime.getHeapUsage');
  return usedSize / 2 ** 20;
}

/**
 * agg-flood for the synthetic tenants (server plan 9.7): `steadyS` at the base rate, then `spikeS` at x`spikeX`
 * (no spike when `spikeS` is 0).
 * Null when PERF_FLOOD=0 or on the mock. Stopped with SIGINT (it drains), then SIGTERM.
 */
export function startFlood(o: {
  steadyS: number;
  spikeS: number;
  spikeX: number;
  tailS?: number;
}): ChildProcess | null {
  if (target() === 'mock' || process.env.PERF_FLOOD === '0') return null;
  const spike = o.spikeS > 0 ? `--spike-at ${o.steadyS}s --spike-x ${o.spikeX} --spike-for ${o.spikeS}s ` : '';
  const args = `${spike}--duration ${o.steadyS + o.spikeS + (o.tailS ?? 10)}s`;
  return spawn('make', ['-s', 'agg-flood', `RATE=${process.env.PERF_RATE ?? '2000/s'}`, `ARGS=${args}`], {
    cwd: REPO,
    stdio: 'ignore',
  });
}

export function stopFlood(p: ChildProcess | null): void {
  if (!p || p.exitCode !== null) return;
  p.kill('SIGINT');
  setTimeout(() => p.exitCode === null && p.kill('SIGTERM'), 5_000).unref();
}

export function writeResult(name: string, data: unknown): string {
  mkdirSync(RESULTS, { recursive: true });
  const file = resolve(RESULTS, `${name}.json`);
  writeFileSync(file, `${JSON.stringify(data, null, 2)}\n`);
  return file;
}
