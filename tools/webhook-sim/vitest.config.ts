import { defineConfig } from 'vitest/config';
// Real HTTP on an ephemeral port, no other infrastructure.
export default defineConfig({ test: { globals: true, include: ['src/**/*.spec.ts'], exclude: ['src/**/*.int-spec.ts'] } });
