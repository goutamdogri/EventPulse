import { DEFAULT_NAT_MAP, describeRedis, parseHostPort, parseNatMap, redisConfigFromEnv } from './config.js';

describe('parseHostPort', () => {
  it.each([
    ['localhost:6379', { host: 'localhost', port: 6379 }],
    ['redis-replica:6379', { host: 'redis-replica', port: 6379 }],
    ['10.0.0.1:26379', { host: '10.0.0.1', port: 26379 }],
    ['[::1]:6379', { host: '::1', port: 6379 }],
  ])('%s', (s, want) => expect(parseHostPort(s)).toEqual(want));

  it.each(['localhost', ':6379', 'a:0', 'a:70000', 'a b:1', 'redis://x:1'])('rejects %s', (s) => expect(() => parseHostPort(s)).toThrow(/host:port/));
});

describe('parseNatMap', () => {
  it('maps announced addresses to reachable ones (the ioredis shape)', () => {
    expect(parseNatMap(DEFAULT_NAT_MAP)).toEqual({
      'redis:6379': { host: 'localhost', port: 6379 },
      'redis-replica:6379': { host: 'localhost', port: 6380 },
    });
  });
  it('ignores empty entries and spaces', () => expect(parseNatMap(' a:1=b:2 , ,')).toEqual({ 'a:1': { host: 'b', port: 2 } }));
  it.each(['a:1', '=b:2', 'a:1=b', 'a=b:2'])('rejects %s', (s) => expect(() => parseNatMap(s)).toThrow());
});

describe('redisConfigFromEnv', () => {
  it('defaults: standalone on localhost:6379 db 0, hot budget 50 ms', () => {
    const c = redisConfigFromEnv({});
    expect(c).toMatchObject({ mode: 'standalone', url: 'redis://localhost:6379', db: 0, commandTimeoutMs: 50, connectTimeoutMs: 1000, backgroundCommandTimeoutMs: 2000, viaToxiproxy: false, sentinelName: 'ep-main' });
    expect(c.sentinels).toHaveLength(3);
  });

  it('standalone takes the database from the URL path', () => {
    expect(redisConfigFromEnv({ REDIS_URL: 'redis://localhost:6379/15' }).db).toBe(15);
    expect(() => redisConfigFromEnv({ REDIS_URL: 'redis://localhost:6379/16' })).toThrow(/0-15/);
  });

  it('sentinel: list, name, db, default NAT map', () => {
    const c = redisConfigFromEnv({ REDIS_MODE: 'sentinel', REDIS_SENTINELS: 'h1:1,h2:2', REDIS_SENTINEL_NAME: 'grp', REDIS_DB: '15' });
    expect(c).toMatchObject({ mode: 'sentinel', sentinels: [{ host: 'h1', port: 1 }, { host: 'h2', port: 2 }], sentinelName: 'grp', db: 15 });
    expect(c.natMap['redis-replica:6379']).toEqual({ host: 'localhost', port: 6380 });
  });

  it('REDIS_VIA_TOXIPROXY maps both data nodes to their proxies', () => {
    const c = redisConfigFromEnv({ REDIS_MODE: 'sentinel', REDIS_VIA_TOXIPROXY: '1' });
    expect(c.natMap).toEqual({ 'redis:6379': { host: 'localhost', port: 16379 }, 'redis-replica:6379': { host: 'localhost', port: 16380 } });
  });

  it('a prefix selects another Redis (the cache)', () => {
    const c = redisConfigFromEnv({ REDIS_URL: 'redis://localhost:6379', REDIS_CACHE_URL: 'redis://localhost:6390/3', REDIS_CACHE_COMMAND_TIMEOUT_MS: '10' }, 'REDIS_CACHE');
    expect(c).toMatchObject({ url: 'redis://localhost:6390/3', db: 3, commandTimeoutMs: 10 });
  });

  it('a default URL per prefix', () => expect(redisConfigFromEnv({}, 'REDIS_CACHE', { url: 'redis://localhost:6390' }).url).toBe('redis://localhost:6390'));

  it.each([
    [{ REDIS_MODE: 'cluster' }, /standalone or sentinel/],
    [{ REDIS_COMMAND_TIMEOUT_MS: '0' }, /COMMAND_TIMEOUT_MS/],
    [{ REDIS_COMMAND_TIMEOUT_MS: '1.5' }, /COMMAND_TIMEOUT_MS/],
    [{ REDIS_VIA_TOXIPROXY: 'maybe' }, /boolean/],
    [{ REDIS_URL: 'not a url' }, /not a URL/],
    [{ REDIS_SENTINELS: ',' }, /Empty/],
  ])('rejects %j', (env, re) => expect(() => redisConfigFromEnv(env)).toThrow(re));

  it('describe never prints a password', () => {
    expect(describeRedis(redisConfigFromEnv({ REDIS_URL: 'redis://:secret@localhost:6379/2' }))).toBe('standalone localhost:6379/2');
    expect(describeRedis(redisConfigFromEnv({ REDIS_MODE: 'sentinel', REDIS_VIA_TOXIPROXY: 'true' }))).toMatch(/^sentinel ep-main@localhost:26379,.* via toxiproxy$/);
  });
});
