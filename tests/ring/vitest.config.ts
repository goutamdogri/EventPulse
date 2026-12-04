import { defineConfig } from 'vitest/config';

// Pure CPU (1M-key sweeps): no infrastructure. Generous timeout for the slow CI box.
export default defineConfig({ test: { globals: true, include: ['test/**/*.spec.ts'], testTimeout: 120_000 } });
