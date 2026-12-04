import { defineConfig } from 'vitest/config';

// Unit tests: in-memory limiters, fake clock, fast-check properties. No infrastructure.
export default defineConfig({
  test: { globals: true, include: ['src/**/*.spec.ts'] },
});
