import { defineConfig } from 'vitest/config';

// Unit tests of the test helpers themselves (no infrastructure).
export default defineConfig({
  test: { globals: true, include: ['src/**/*.spec.ts'] },
});
