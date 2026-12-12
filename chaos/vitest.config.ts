import { defineConfig } from 'vitest/config';
export default defineConfig({ test: { globals: true, include: ['runner/**/*.spec.ts', 'injectors/**/*.spec.ts'] } });
