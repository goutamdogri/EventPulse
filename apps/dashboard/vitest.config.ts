import { defineConfig, mergeConfig } from 'vitest/config';
import viteConfig from './vite.config';

// Unit and component tests in jsdom: Vitest + React Testing Library + MSW (msw/node). No backend, no browser.
export default defineConfig((env) =>
  mergeConfig(
    viteConfig(env),
    defineConfig({
      test: {
        globals: true,
        environment: 'jsdom',
        setupFiles: ['./src/test/setup.ts'],
        include: ['src/**/*.spec.{ts,tsx}'],
        restoreMocks: true,
      },
    }),
  ),
);
