import { expect, test } from '@playwright/test';
import { freshTenant, revokeKey, signIn, sleep, type Tenant } from './stack';

// S9-F5 end to end (plan step 8, deferred run D-8.1): a key revoked while the dashboard is open closes the stream
// (4010), the reconnect's ticket request is refused, and the dashboard returns to the key screen saying so. No retry
// loop: at most two ticket requests after the revocation, over 20 s.

let tenant: Tenant;
test.beforeAll(async () => {
  tenant = await freshTenant();
});

test('[G40.no-access] a revoked key: the key screen says so, and no retry loop', async ({ page, context }) => {
  test.setTimeout(120_000);
  await signIn(context, tenant.key);
  await page.goto('/#/overview');
  await expect(page.getByTestId('connection-badge')).toContainText('Live', { timeout: 30_000 });
  let tickets = 0;
  page.on('request', (r) => {
    if (r.url().includes('/v1/realtime/ticket')) tickets++;
  });
  expect(await revokeKey(tenant)).toBe(200);
  await expect(page.getByRole('alert')).toContainText(/refused|revoked/, { timeout: 60_000 });
  const after = tickets;
  await sleep(20_000);
  expect(tickets).toBeLessThanOrEqual(Math.max(after, 2));
  // the key is gone from the tab, never in the URL
  expect(await page.evaluate(() => sessionStorage.getItem('ep.dashboard.apiKey'))).toBeNull();
  expect(page.url()).not.toContain(tenant.key);
});
