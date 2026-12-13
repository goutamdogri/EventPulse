import type { IncomingMessage, ServerResponse } from 'node:http';
import { badModeFrom, badModeMiddleware } from './bad-mode.js';

const req = (method: string, url: string) => ({ method, url }) as IncomingMessage;
function res() {
  const r = { statusCode: 200, body: '', headers: {} as Record<string, string>, setHeader(k: string, v: string) { r.headers[k] = v; }, end(b: string) { r.body = b; } };
  return r as typeof r & ServerResponse;
}

describe('bad mode (S7 step 7b rollback drill)', () => {
  it('is off unless EP_BAD_MODE is set, and refuses unknown modes', () => {
    expect(badModeFrom({})).toBeUndefined();
    expect(badModeFrom({ EP_BAD_MODE: '' })).toBeUndefined();
    expect(() => badModeFrom({ EP_BAD_MODE: 'slwo' })).toThrow(/not one of/);
    expect(badModeFrom({ EP_BAD_MODE: 'slow' })).toEqual({ mode: 'slow', slowMs: 80, errorRatio: 0.05, leakBytes: 2048 });
    expect(badModeFrom({ EP_BAD_MODE: 'errors', BAD_ERROR_RATIO: '2' })?.errorRatio).toBe(1);
  });

  it('errors: answers the configured share of POST /v1/events with 500, nothing else', () => {
    const mw = badModeMiddleware(badModeFrom({ EP_BAD_MODE: 'errors' })!, () => 0.01);
    const r = res();
    let next = 0;
    mw(req('POST', '/v1/events'), r, () => next++);
    expect(r.statusCode).toBe(500);
    expect(next).toBe(0);
    mw(req('GET', '/v1/events/x'), res(), () => next++);
    const ok = badModeMiddleware(badModeFrom({ EP_BAD_MODE: 'errors' })!, () => 0.5);
    ok(req('POST', '/v1/events'), res(), () => next++);
    expect(next).toBe(2);
  });

  it('slow: delays POST /v1/events', async () => {
    const mw = badModeMiddleware(badModeFrom({ EP_BAD_MODE: 'slow', BAD_SLOW_MS: '30' })!);
    const t0 = Date.now();
    await new Promise<void>((done) => mw(req('POST', '/v1/events?x=1'), res(), done));
    expect(Date.now() - t0).toBeGreaterThanOrEqual(25);
  });

  it('leak: keeps memory per request', () => {
    const mw = badModeMiddleware(badModeFrom({ EP_BAD_MODE: 'leak', BAD_LEAK_BYTES: '100' })!);
    for (let i = 0; i < 3; i++) mw(req('POST', '/v1/events'), res(), () => undefined);
    expect(mw.kept.length).toBe(3);
    expect(mw.kept[0].length).toBe(100);
  });
});
