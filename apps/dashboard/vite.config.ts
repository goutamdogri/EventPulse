import { fileURLToPath } from 'node:url';
import { defineConfig, loadEnv, type ProxyOptions } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';

// Same origin, always. In development the Vite server proxies the API exactly like the edge routes do
// (deploy/envoy/envoy.yaml): /v1/realtime/ticket -> query-api, /v1/realtime/* -> gateways (WebSocket + SSE),
// /v1/* -> query-api. By default everything goes to the edge (:8080, make edge-up); without an edge, point the two
// halves at a gateway and query-api directly:
//   VITE_GATEWAY=http://localhost:8120 VITE_QUERY=http://localhost:8050 make dashboard-dev
// The browser's Origin stays http://localhost:5173, which the gateway and query-api accept by default (CORS_ORIGINS).
// Mock mode (vite --mode mock) proxies nothing: MSW and the mock transport answer in the page.
const protocolSrc = fileURLToPath(new URL('../../packages/realtime-protocol/src/index.ts', import.meta.url));

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), 'VITE_');
  const edge = env.VITE_EDGE || 'http://localhost:8080';
  const gateway = env.VITE_GATEWAY || edge;
  const query = env.VITE_QUERY || edge;
  const proxy: Record<string, ProxyOptions> =
    mode === 'mock'
      ? {}
      : {
          // order matters: the first matching prefix wins
          '/v1/realtime/ticket': { target: query },
          '/v1/realtime/': { target: gateway, ws: true },
          '/v1/': { target: query },
        };

  return {
    plugins: [react(), tailwindcss()],
    resolve: {
      // the protocol package is browser-safe TypeScript: use its source, no build step in development
      alias: {
        '@eventpulse/realtime-protocol': protocolSrc,
        // perf builds (`vite build --mode perf`, plan step 7): React's profiling build, so <Profiler> reports commits
        // in an optimised bundle (the production build drops onRender)
        ...(mode === 'perf' ? { 'react-dom/client': 'react-dom/profiling' } : {}),
      },
    },
    // the MSW service worker exists only in mock mode; production builds never ship it
    publicDir: mode === 'mock' ? 'mock-public' : false,
    server: { port: 5173, strictPort: true, proxy },
    preview: { port: 4173, strictPort: true, proxy },
    build: { outDir: 'dist', sourcemap: true, target: 'es2022' },
  };
});
