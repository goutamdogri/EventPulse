import { parseEndpoint } from './endpoints.service.js';

const paths = (r: ReturnType<typeof parseEndpoint>) => (r.ok ? [] : r.errors.map((e) => e.path));

describe('parseEndpoint', () => {
  it('fills the defaults', () => {
    expect(parseEndpoint({ url: 'https://hooks.example.com/x?a=1' }, false)).toEqual({
      ok: true,
      endpoint: { url: 'https://hooks.example.com/x?a=1', description: null, enabled: true, max_concurrency: 2, timeout_ms: 5000 },
    });
  });

  it.each([
    ['http without WEBHOOK_ALLOW_HTTP', { url: 'http://x.example/h' }, ['url']],
    ['relative', { url: '/hook' }, ['url']],
    ['other scheme', { url: 'ftp://x.example/h' }, ['url']],
    ['credentials', { url: 'https://u:p@x.example/h' }, ['url']],
    ['fragment', { url: 'https://x.example/h#f' }, ['url']],
    ['too long', { url: `https://x.example/${'a'.repeat(2048)}` }, ['url']],
    ['missing url', {}, ['url']],
    ['bounds and types', { url: 'https://x.example', max_concurrency: 0, timeout_ms: 99, enabled: 'yes', description: 'd'.repeat(257) }, ['description', 'enabled', 'max_concurrency', 'timeout_ms']],
    ['unknown field', { url: 'https://x.example', secret: 's' }, ['secret']],
  ])('rejects %s', (_n, body, expected) => {
    expect(paths(parseEndpoint(body, false)).sort()).toEqual(expected);
  });

  it('http is allowed with WEBHOOK_ALLOW_HTTP (local simulator)', () => {
    expect(parseEndpoint({ url: 'http://localhost:8090/hook' }, true).ok).toBe(true);
  });

  it('not an object', () => {
    expect(parseEndpoint([1], false).ok).toBe(false);
  });
});
