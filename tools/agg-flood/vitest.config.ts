import { defineConfig } from 'vitest/config';
// Pure parts: the record generator, the rate schedule, the trend fit. No infrastructure.
export default defineConfig({ test: { globals: true, include: ['src/**/*.spec.ts'] } });
