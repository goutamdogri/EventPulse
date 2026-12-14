import { expect, test } from '@playwright/test';
import { freshTenant, signIn, startTraffic, totalProbe, watchPage, type Tenant } from './stack';

// S9-F1, S9-F8 end to end through the edge (plan step 8, deferred run D-8.1): a fresh tenant's events reach the
// Overview's "All types" strip within 10 s, over WebSocket and again over Server-Sent Events.

let tenant: Tenant;
test.beforeAll(async () => {
  tenant = await freshTenant();
});

for (const transport of ['ws', 'sse'] as const) {
  test(`[G40.live${transport === 'sse' ? '-sse' : ''}] the Overview goes live and the total moves within 10 s (${transport})`, async ({
    page,
    context,
  }) => {
    test.setTimeout(120_000);
    await signIn(context, tenant.key);
    await page.goto(`/${transport === 'sse' ? '?transport=sse' : ''}#/overview`);
    const badge = page.getByTestId('connection-badge');
    await expect(badge).toContainText('Live', { timeout: 30_000 });
    await expect(badge).toContainText(transport === 'sse' ? 'Server-Sent Events' : 'WebSocket');
    const w = await watchPage(page);
    const before = await totalProbe(page);
    const stop = startTraffic(tenant, 'ui.e2e.live');
    try {
      // the total of the current minute grows: new events reached the chart (ingest, pipeline, gateway, browser)
      await expect
        .poll(async () => (await totalProbe(page)).y ?? 0, { timeout: 10_000, intervals: [250] })
        .toBeGreaterThan(before.y ?? 0);
      await expect(page.locator('[data-chart="total"]')).toBeVisible();
      // the data age the header shows is within the SLO while events flow
      await expect(page.locator('[data-state]').first()).toHaveAttribute('data-state', 'live');
    } finally {
      await stop();
    }
    expect(w.errors).toEqual([]);
  });
}
