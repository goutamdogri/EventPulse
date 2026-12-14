import { afterEach, describe, expect, it, vi } from 'vitest';
import { http, HttpResponse } from 'msw';
import { PATH_TICKET } from '@eventpulse/realtime-protocol';
import { server } from '../../mocks/node';
import { MOCK_API_KEY } from '../../mocks/handlers';

// The ticket mutation and the key's hygiene through a whole connection: the key goes only into the ticket request's
// Authorization header, never into a URL, a Redux action or state, a thrown error, or the debug log (?debug=1 on).

afterEach(() => {
  window.history.replaceState(null, '', '/');
  vi.restoreAllMocks();
  vi.resetModules();
});

/** Fresh modules with ?debug=1 set before debug.ts reads it. */
async function load() {
  window.history.replaceState(null, '', '/?debug=1');
  vi.resetModules();
  const [{ setupStore }, { ticketFetcher, ticketResult }, { credentials }, { RealtimeConnection }, { WsTransport }] =
    await Promise.all([
      import('../../app/store'),
      import('./realtimeApi'),
      import('../../services/credentials'),
      import('../../realtime/connection'),
      import('../../realtime/ws'),
    ]);
  return { setupStore, ticketFetcher, ticketResult, credentials, RealtimeConnection, WsTransport };
}

describe('issueTicket', () => {
  it('maps 201 to a ticket, 401 to bad_key, 429 to retry with Retry-After, 503 / network to retry', async () => {
    const { ticketResult } = await load();
    expect(
      ticketResult({ data: { ticket: 'tk', expires_at: '', ws_url: '', sse_url: '', heartbeat_ms: 15_000 } }),
    ).toEqual({ ok: true, ticket: 'tk' });
    const err = (status: number | 'network', retryAfterS: number | null = null) => ({
      error: { status, code: null, message: '', retryAfterS, reason: null, body: null },
    });
    expect(ticketResult(err(401))).toEqual({ ok: false, reason: 'bad_key' });
    expect(ticketResult(err(429, 3))).toEqual({ ok: false, reason: 'retry', retryAfterMs: 3_000 });
    expect(ticketResult(err(503))).toEqual({ ok: false, reason: 'retry' });
    expect(ticketResult(err('network'))).toEqual({ ok: false, reason: 'retry' });
  });

  it('the key is sent only as the Bearer header, and the ticket is not kept in Redux state', async () => {
    const { setupStore, ticketFetcher, credentials } = await load();
    let auth: string | null = null;
    server.use(
      http.post(PATH_TICKET, ({ request }) => {
        auth = request.headers.get('authorization');
        return HttpResponse.json(
          { ticket: 'rt1.secret-ticket', expires_at: '', ws_url: '', sse_url: '', heartbeat_ms: 15_000 },
          { status: 201 },
        );
      }),
    );
    credentials.set(MOCK_API_KEY);
    const store = setupStore();
    const r = await ticketFetcher(store.dispatch)();
    expect(r).toEqual({ ok: true, ticket: 'rt1.secret-ticket' });
    expect(auth).toBe(`Bearer ${MOCK_API_KEY}`);
    const state = JSON.stringify(store.getState());
    expect(state).not.toContain('secret-ticket');
    expect(state).not.toContain(MOCK_API_KEY);
  });

  it('through a whole connection the key is in no URL, no thrown error and no log line', async () => {
    const { setupStore, ticketFetcher, credentials, RealtimeConnection, WsTransport } = await load();
    const logged: unknown[][] = [];
    for (const m of ['debug', 'log', 'info', 'warn', 'error'] as const) {
      vi.spyOn(console, m).mockImplementation((...a: unknown[]) => void logged.push(a));
    }
    const urls: string[] = [];
    class RecordingWs {
      readyState = 0;
      onopen = null;
      onmessage: ((ev: MessageEvent) => void) | null = null;
      onclose: ((ev: CloseEvent) => void) | null = null;
      onerror = null;
      constructor(url: string) {
        urls.push(url);
        // the server refuses: a close without a code, so the client logs and retries
        queueMicrotask(() => this.onclose?.(new CloseEvent('close', { code: 1006 })));
      }
      send() {}
      close() {}
    }
    credentials.set(MOCK_API_KEY);
    const store = setupStore();
    const errors: unknown[] = [];
    const conn = new RealtimeConnection({
      transport: () => new WsTransport(RecordingWs, new URL('http://localhost/')),
      getTicket: ticketFetcher(store.dispatch),
      random: () => 0,
      sink: { onFrame: () => {}, onState: () => {}, onResyncing: () => {} },
    });
    try {
      conn.start();
      await vi.waitFor(() => expect(urls.length).toBeGreaterThanOrEqual(2), { timeout: 3_000 });
    } catch (e) {
      errors.push(e);
    } finally {
      conn.stop();
    }
    expect(logged.length).toBeGreaterThan(0); // debug is on: the check below is not vacuous
    const everything = JSON.stringify({
      urls,
      logged: logged.map((a) => a.map(String)),
      errors: errors.map(String),
      state: store.getState(),
    });
    expect(everything).not.toContain(MOCK_API_KEY);
    expect(urls[0]).toMatch(/^ws:\/\/localhost\/v1\/realtime\/ws\?ticket=/);
  });
});
