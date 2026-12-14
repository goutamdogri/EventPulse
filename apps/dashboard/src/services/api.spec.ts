import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';
import { server } from '../mocks/node';
import { MOCK_API_KEY } from '../mocks/handlers';
import { setupStore } from '../app/store';
import { enterKey, selectHasKey, selectKeyRejected } from '../features/auth/authSlice';
import { api, toApiError } from './api';
import { createCredentials, credentials } from './credentials';

// A test-only endpoint injected the way features inject theirs.
const testApi = api.injectEndpoints({
  endpoints: (b) => ({
    probe: b.query<{ ok: boolean }, void>({ query: () => 'v1/_probe' }),
  }),
});

describe('credentials', () => {
  it('keeps the key in memory and in the given storage only, trimmed', () => {
    const store = new Map<string, string>();
    const storage = {
      getItem: (k: string) => store.get(k) ?? null,
      setItem: (k: string, v: string) => void store.set(k, v),
      removeItem: (k: string) => void store.delete(k),
    };
    const c = createCredentials(storage);
    expect(c.get()).toBeNull();
    c.set('  abc  ');
    expect(c.get()).toBe('abc');
    expect([...store.values()]).toEqual(['abc']);
    // a new page load reads it back
    expect(createCredentials(storage).get()).toBe('abc');
    c.clear();
    expect(c.get()).toBeNull();
    expect(store.size).toBe(0);
  });

  it('refuses an empty key and survives a storage that throws', () => {
    const broken = {
      getItem: () => {
        throw new Error('denied');
      },
      setItem: () => {
        throw new Error('denied');
      },
      removeItem: () => {
        throw new Error('denied');
      },
    };
    const c = createCredentials(broken);
    expect(() => c.set('   ')).toThrow(/empty/);
    c.set('k');
    expect(c.get()).toBe('k');
  });

  it('never puts the key into Redux state', () => {
    const store = setupStore();
    store.dispatch(enterKey('super-secret-value', 'acme'));
    expect(JSON.stringify(store.getState())).not.toContain('super-secret-value');
    expect(selectHasKey(store.getState())).toBe(true);
    expect(credentials.get()).toBe('super-secret-value');
  });
});

describe('base query', () => {
  it('sends the key as a Bearer header, same origin', async () => {
    let seen: { auth: string | null; origin: string } | null = null;
    server.use(
      http.get('/v1/_probe', ({ request }) => {
        seen = { auth: request.headers.get('authorization'), origin: new URL(request.url).origin };
        return HttpResponse.json({ ok: true });
      }),
    );
    const store = setupStore();
    store.dispatch(enterKey(MOCK_API_KEY));
    const res = await store.dispatch(testApi.endpoints.probe.initiate());
    expect(res.data).toEqual({ ok: true });
    expect(seen).toEqual({ auth: `Bearer ${MOCK_API_KEY}`, origin: window.location.origin });
  });

  it('a 401 rejects the key: auth state cleared, stored key forgotten, API cache reset', async () => {
    server.use(
      http.get('/v1/_probe', () =>
        HttpResponse.json({ statusCode: 401, error: 'unauthorized', message: 'invalid API key' }, { status: 401 }),
      ),
    );
    const store = setupStore();
    store.dispatch(enterKey('wrong'));
    // the reset (below) also drops this query's own entry, so the outcome is read from the state
    await store.dispatch(testApi.endpoints.probe.initiate());
    expect(selectHasKey(store.getState())).toBe(false);
    expect(selectKeyRejected(store.getState())).toBe('bad_key');
    expect(credentials.get()).toBeNull();
    expect(Object.keys(store.getState().api.queries)).toEqual([]);
  });

  it('maps API errors to one shape, with Retry-After', async () => {
    server.use(
      http.get('/v1/_probe', () =>
        HttpResponse.json(
          { statusCode: 429, error: 'rate_limited', message: 'slow down' },
          { status: 429, headers: { 'retry-after': '3' } },
        ),
      ),
    );
    const store = setupStore();
    store.dispatch(enterKey(MOCK_API_KEY));
    const res = await store.dispatch(testApi.endpoints.probe.initiate());
    expect(res.error).toEqual({
      status: 429,
      code: 'rate_limited',
      message: 'slow down',
      retryAfterS: 3,
      reason: null,
      body: { statusCode: 429, error: 'rate_limited', message: 'slow down' },
    });
    expect(selectHasKey(store.getState())).toBe(true);
  });

  it('maps transport failures', () => {
    expect(toApiError({ status: 'FETCH_ERROR', error: 'x' }).status).toBe('network');
    expect(toApiError({ status: 'TIMEOUT_ERROR', error: 'x' }).status).toBe('timeout');
    expect(toApiError({ status: 'PARSING_ERROR', error: 'x', originalStatus: 200, data: '' }).status).toBe('parse');
    expect(toApiError({ status: 502, data: 'Bad Gateway' })).toEqual({
      status: 502,
      code: null,
      message: 'HTTP 502',
      retryAfterS: null,
      reason: null,
      body: null,
    });
  });
});
