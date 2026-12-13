import { defineConfig } from 'vitest/config';
// Pure parts: the seed plan, scenario timelines, the runner with fake actions (dry runs, cleanup). No infrastructure.
export default defineConfig({ test: { globals: true, include: ['src/**/*.spec.ts'] } });
