import { http, HttpResponse } from 'msw';
import { PATH_STATUS, PATH_TICKET } from '@eventpulse/realtime-protocol';

// MSW request handlers: the HTTP API as docs/api-contract.md describes it, for the component tests (msw/node) and
// for mock mode in the browser (msw/browser). Features add their endpoints' handlers here as they are built.
// Any request without a handler fails a test (onUnhandledRequest: 'error').

/** The key the mock API accepts; any other key gets 401 like the real API. Not a real key. */
export const MOCK_API_KEY = 'mock-key';

const unauthorized = () =>
  HttpResponse.json({ statusCode: 401, error: 'unauthorized', message: 'invalid API key' }, { status: 401 });

const authorized = (request: Request) => {
  const auth = request.headers.get('authorization');
  // mock mode in the browser accepts any key, so the UI can be tried without one
  if (import.meta.env.MODE === 'mock') return auth !== null;
  return auth === `Bearer ${MOCK_API_KEY}`;
};

export const handlers = [
  http.post(PATH_TICKET, ({ request }) => {
    if (!authorized(request)) return unauthorized();
    const origin = new URL(request.url).origin;
    return HttpResponse.json(
      {
        ticket: 'rt1.mock.mock',
        expires_at: new Date(Date.now() + 30_000).toISOString(),
        ws_url: `${origin.replace(/^http/, 'ws')}/v1/realtime/ws`,
        sse_url: `${origin}/v1/realtime/sse`,
        heartbeat_ms: 15_000,
      },
      { status: 201, headers: { 'cache-control': 'no-store' } },
    );
  }),

  http.get(PATH_STATUS, () =>
    HttpResponse.json({
      instance: 'mock-1',
      boot: 'mock',
      ready: true,
      draining: false,
      pipeline: 'live',
      watermark_ms: Date.now() - 1_000,
      last_probe_at: Date.now() - 500,
      connections: 1,
      warmup_done_at: new Date().toISOString(),
      freshness: { p50_s: 0.9, p99_s: 2.4 },
    }),
  ),
];
