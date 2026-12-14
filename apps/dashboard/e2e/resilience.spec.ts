import { expect, test } from '@playwright/test';
import {
  freshTenant,
  gateways,
  pause,
  resume,
  resumeAll,
  setting,
  signIn,
  sleep,
  startTraffic,
  totalProbe,
  watchPage,
  type Tenant,
} from './stack';

// S9-F8 end to end (plan step 8, deferred runs D-3.1, D-3.2, D-8.1). The UI never shows stale or offline data as live:
//   gateways frozen (SIGSTOP: no frame, no close, what a dead host looks like) -> "Offline" within 2 heartbeats; on
//   SIGCONT "Live" again on its own, no reload, no page error;
//   processor frozen -> the "stalled" banner, and the chart's line does not follow the clock (no flat line).
// Every pause is undone in afterEach (and on exit). Only processes make up started are touched.

const HEARTBEAT_MS = (() => {
  try {
    return Number(setting('realtime-gateway', 'GW_HEARTBEAT_MS'));
  } catch {
    return 15_000;
  }
})();

let tenant: Tenant;
let stopTraffic: (() => Promise<void>) | null = null;
test.beforeAll(async () => {
  tenant = await freshTenant();
  stopTraffic = startTraffic(tenant, 'ui.e2e.resilience', 2);
});
test.afterAll(async () => {
  await stopTraffic?.();
});
test.afterEach(() => resumeAll());

test('[G40.offline] gateways frozen: "Offline" within 2 heartbeats, then "Live" again with no reload', async ({
  page,
  context,
}) => {
  test.setTimeout(4 * HEARTBEAT_MS + 120_000);
  await signIn(context, tenant.key);
  await page.goto('/#/overview');
  const badge = page.getByTestId('connection-badge');
  await expect(badge).toContainText('Live', { timeout: 30_000 });
  const w = await watchPage(page);
  const gws = gateways();
  expect(gws.length).toBeGreaterThan(0);
  for (const g of gws) pause(g);
  const t0 = Date.now();
  await expect(badge).toContainText('Offline', { timeout: 2 * HEARTBEAT_MS + 5_000 });
  const offlineAfter = Date.now() - t0;
  expect(offlineAfter).toBeLessThanOrEqual(2 * HEARTBEAT_MS + 5_000);
  // offline is never shown as live: the data age says "not connected"
  await expect(page.locator('[data-state="live"]')).toHaveCount(0);
  for (const g of gws) resume(g);
  await expect(badge).toContainText('Live', { timeout: 60_000 });
  expect(await w.reloaded()).toBe(false);
  expect(w.errors).toEqual([]);
  test.info().annotations.push({ type: 'offline-after-ms', description: String(offlineAfter) });
});

test('[G40.stalled] processor frozen: the stalled banner, and no line drawn past the last point', async ({
  page,
  context,
}) => {
  test.setTimeout(240_000);
  await signIn(context, tenant.key);
  await page.goto('/#/overview');
  await expect(page.getByTestId('connection-badge')).toContainText('Live', { timeout: 30_000 });
  const w = await watchPage(page);
  pause('processor');
  await expect(page.getByTestId('status-banner')).toHaveAttribute('data-kind', 'stalled', { timeout: 60_000 });
  // over 70 s (one minute boundary at least) the newest point stays where the data stopped
  const at = (await totalProbe(page)).x;
  for (let i = 0; i < 14; i++) {
    await sleep(5_000);
    const p = await totalProbe(page);
    expect(p.x === null || at === null || p.x <= at, `the line moved on to ${p.x} while stalled (was ${at})`).toBe(
      true,
    );
  }
  await expect(page.locator('[data-state="live"]')).toHaveCount(0);
  resume('processor');
  await expect(page.getByTestId('status-banner')).toHaveCount(0, { timeout: 120_000 });
  expect(w.errors).toEqual([]);
});
