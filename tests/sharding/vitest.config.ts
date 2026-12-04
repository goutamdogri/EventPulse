import { defineConfig } from 'vitest/config';

// Static checks over the repository's source (no infrastructure): make sharding-lint.
export default defineConfig({ test: { globals: true, include: ['test/**/*.spec.ts'], exclude: ['test/**/*.int-spec.ts'] } });
