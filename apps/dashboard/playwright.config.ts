import { defineConfig, devices } from '@playwright/test';

// End-to-end and browser-performance specs (plan steps 7 and 8). Chromium only: CPU throttling and heap sampling use
// the Chrome DevTools Protocol. @playwright/test is pinned to 1.60.0, the version whose Chromium (revision 1223) is
// already in ~/.cache/ms-playwright, so nothing is downloaded.
//
// Default target: the edge (http://localhost:8080, the full stack: make up + make demo-seed). DASHBOARD_URL
// overrides it, e.g. the mock dev server (make dashboard-mock -> http://localhost:5173) for specs that need no backend.
export default defineConfig({
  testDir: './e2e',
  timeout: 60_000,
  fullyParallel: false,
  workers: 1,
  retries: 0,
  reporter: [['list'], ['json', { outputFile: process.env.PW_JSON_REPORT ?? 'test-results/report.json' }]],
  use: {
    baseURL: process.env.DASHBOARD_URL ?? 'http://localhost:8080',
    trace: 'retain-on-failure',
  },
  // two projects: the e2e specs (make dashboard-e2e, plan step 8) and the measurements (make dashboard-perf and
  // dashboard-soak, step 7), so the e2e run never starts an hour-long soak
  projects: [
    { name: 'e2e', testIgnore: /(perf|soak)\.spec\.ts$/, use: { ...devices['Desktop Chrome'] } },
    { name: 'perf', testMatch: /(perf|soak)\.spec\.ts$/, use: { ...devices['Desktop Chrome'] } },
  ],
});
