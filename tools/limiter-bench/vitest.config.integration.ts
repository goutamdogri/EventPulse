import { defineConfig } from 'vitest/config';
// The bench smoke: every limiter for ~1 s against Redis database 15, and the JSON it writes is valid.
export default defineConfig({ test: { globals: true, include: ['src/**/*.int-spec.ts'], testTimeout: 120_000 } });
