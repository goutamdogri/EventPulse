import { defineConfig } from 'vitest/config';
// Pure parts: patterns, oracles, statistics, Redis INFO parsing. No infrastructure.
export default defineConfig({ test: { globals: true, include: ['src/**/*.spec.ts'], exclude: ['src/**/*.int-spec.ts'] } });
