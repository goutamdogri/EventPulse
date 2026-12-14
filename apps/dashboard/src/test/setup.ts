import '@testing-library/jest-dom/vitest';
import { cleanup } from '@testing-library/react';
import { afterAll, afterEach, beforeAll } from 'vitest';
import { server } from '../mocks/node';
import { credentials } from '../services/credentials';
import { tenantKeys } from '../services/tenantKeys';

// jsdom has no canvas, Path2D or matchMedia; uPlot needs all three. A canvas context that accepts every call and
// draws nothing: tests read the chart through its HTML (legend, table), not its pixels.
if (typeof window.matchMedia !== 'function') {
  window.matchMedia = (query: string) =>
    ({
      matches: false,
      media: query,
      onchange: null,
      addListener: () => {},
      removeListener: () => {},
      addEventListener: () => {},
      removeEventListener: () => {},
      dispatchEvent: () => false,
    }) as MediaQueryList;
}
if (typeof globalThis.Path2D === 'undefined') {
  globalThis.Path2D = class {
    addPath() {}
    closePath() {}
    moveTo() {}
    lineTo() {}
    bezierCurveTo() {}
    quadraticCurveTo() {}
    arc() {}
    arcTo() {}
    ellipse() {}
    rect() {}
    roundRect() {}
  } as unknown as typeof Path2D;
}
HTMLCanvasElement.prototype.getContext = function getContext(this: HTMLCanvasElement) {
  const ctx: Record<string | symbol, unknown> = { canvas: this };
  return new Proxy(ctx, {
    get: (t, k) => (k in t ? t[k] : k === 'measureText' ? () => ({ width: 8 }) : () => undefined),
    set: (t, k, v) => {
      t[k] = v;
      return true;
    },
  });
} as unknown as typeof HTMLCanvasElement.prototype.getContext;

// HTTP is mocked at the network layer (MSW), never by mocking fetch or RTK Query. A request without a handler fails.
beforeAll(() => server.listen({ onUnhandledRequest: 'error' }));
afterEach(() => {
  server.resetHandlers();
  cleanup();
  credentials.clear();
  tenantKeys.clear();
  sessionStorage.clear();
  window.location.hash = '';
});
afterAll(() => server.close());
