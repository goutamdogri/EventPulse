import { describe, expect, it } from 'vitest';
import { REDACTED, actionSanitizer, redact, stateSanitizer } from './sanitize';

describe('DevTools sanitizers', () => {
  it('blank a ticket anywhere in an action (the RTK Query mutation result)', () => {
    const action = {
      type: 'api/executeMutation/fulfilled',
      payload: { ticket: 'rt1.claims.sig', ws_url: 'ws://x/v1/realtime/ws', heartbeat_ms: 15000 },
      meta: { baseQueryMeta: { request: { headers: { authorization: 'Bearer k' } } } },
    };
    const out = actionSanitizer(action);
    expect(out.payload.ticket).toBe(REDACTED);
    expect(out.payload.ws_url).toBe('ws://x/v1/realtime/ws');
    expect(out.meta.baseQueryMeta.request.headers.authorization).toBe(REDACTED);
    expect(action.payload.ticket).toBe('rt1.claims.sig'); // the real action is untouched
  });

  it('blank secrets in state, inside arrays too, and leave other values alone', () => {
    const state = { api: { mutations: { a: { data: { ticket: 't' } } } }, list: [{ key: 'k', n: 1 }], n: 2 };
    expect(stateSanitizer(state)).toEqual({
      api: { mutations: { a: { data: { ticket: REDACTED } } } },
      list: [{ key: REDACTED, n: 1 }],
      n: 2,
    });
    expect(redact(null)).toBeNull();
    expect(redact('ticket')).toBe('ticket');
  });
});
