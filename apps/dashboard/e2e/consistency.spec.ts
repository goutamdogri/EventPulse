import { expect, test } from '@playwright/test';
import { freshTenant, sendEvent, signIn, storedCounts, type Tenant } from './stack';

// S9-F7 end to end (plan step 8, deferred runs D-5.2, D-8.1): after quiet time the Overview shows what the Query API
// stores, for the same windows. A fresh tenant, so the counts are exactly what this spec sent: three types with
// different counts, all in the previous minute; then the "Last minute" cells (data-ws, data-v: exact, the text is
// abbreviated) against GET /v1/aggregates.

const TYPES: [string, number][] = [
  ['ui.e2e.one', 7],
  ['ui.e2e.two', 13],
  ['ui.e2e.three', 21],
];

let tenant: Tenant;
test.beforeAll(async () => {
  tenant = await freshTenant();
});

test('[G40.consistency] after quiet time the Overview equals the Query API for the same windows', async ({
  page,
  context,
}) => {
  test.setTimeout(240_000);
  const minute = Math.floor(Date.now() / 60_000) * 60_000 - 60_000;
  for (const [type, n] of TYPES)
    for (let i = 0; i < n; i++) expect(await sendEvent(tenant, type, minute + 1_000 + i * 100)).toBe(202);
  await signIn(context, tenant.key);
  await page.goto('/#/overview');
  await expect(page.getByTestId('connection-badge')).toContainText('Live', { timeout: 30_000 });

  const cell = (type: string) => page.locator(`tr[data-type="${type}"] [data-testid="last-minute"]`);
  for (const [type, n] of TYPES) {
    await expect(cell(type)).toHaveAttribute('data-ws', String(minute), { timeout: 120_000 });
    await expect(cell(type)).toHaveAttribute('data-v', String(n), { timeout: 120_000 });
  }
  // the store agrees, window for window (it may lag the stream: poll)
  for (const [type, n] of TYPES)
    await expect
      .poll(async () => (await storedCounts(tenant, type, minute, minute + 60_000)).get(minute) ?? 0, {
        timeout: 120_000,
        intervals: [2_000],
      })
      .toBe(n);
  // and the UI still shows the same after the store caught up (no late correction either side)
  for (const [type, n] of TYPES) await expect(cell(type)).toHaveAttribute('data-v', String(n));
});
