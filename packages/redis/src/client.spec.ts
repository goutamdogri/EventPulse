import { Registry } from '@prometheus-io/client';
import { buildRedisOptions, instrument, reconnectDelay } from './client.js';
import { redisConfigFromEnv } from './config.js';
import { RedisMetrics, classifyRedisError } from './metrics.js';
import { defineScripts } from './scripts.js';

describe('buildRedisOptions', () => {
  const standalone = redisConfigFromEnv({ REDIS_COMMAND_TIMEOUT_MS: '5' });
  const sentinel = redisConfigFromEnv({ REDIS_MODE: 'sentinel', REDIS_DB: '15', REDIS_COMMAND_TIMEOUT_MS: '5' });

  it('hot profile: fixed budget, no offline queue, no retries, no resend', () => {
    const o = buildRedisOptions(standalone, 'hot', { name: 'limiter' });
    expect(o).toMatchObject({ commandTimeout: 5, maxRetriesPerRequest: 0, enableOfflineQueue: false, autoResendUnfulfilledCommands: false, connectionName: 'ep-limiter', lazyConnect: false });
  });

  it('background profile: ioredis defaults for queueing and retries, longer budget', () => {
    const o = buildRedisOptions(standalone, 'background', { name: 'rule-state' });
    expect(o.commandTimeout).toBe(2000);
    expect(o).not.toHaveProperty('maxRetriesPerRequest');
    expect(o).not.toHaveProperty('enableOfflineQueue');
  });

  it('sentinel: group, db, natMap, failover detector, configured sentinels only', () => {
    const o = buildRedisOptions(sentinel, 'hot', { name: 'x' });
    expect(o).toMatchObject({ name: 'ep-main', db: 15, role: 'master', failoverDetector: true, updateSentinels: false });
    expect(o.sentinels).toEqual([{ host: 'localhost', port: 26379 }, { host: 'localhost', port: 26380 }, { host: 'localhost', port: 26381 }]);
    expect(o.natMap).toEqual(sentinel.natMap);
    expect(o.enableOfflineQueue).toBe(false);
  });

  it('standalone options carry no sentinel fields', () => {
    const o = buildRedisOptions(standalone, 'hot', { name: 'x' });
    expect(o).not.toHaveProperty('sentinels');
    expect(o).not.toHaveProperty('natMap');
  });

  it('reconnect backoff doubles to 2 s and stays there', () => {
    expect([0, 1, 2, 3, 4, 5, 6, 50].map(reconnectDelay)).toEqual([100, 200, 400, 800, 1600, 2000, 2000, 2000]);
  });
});

describe('classifyRedisError', () => {
  it.each([
    ['Command timed out', 'timeout'],
    ['READONLY You can\'t write against a read only replica.', 'readonly'],
    ['NOSCRIPT No matching script.', 'noscript'],
    ['connect ECONNREFUSED 127.0.0.1:6379', 'conn'],
    ['Stream isn\'t writeable and enableOfflineQueue options is false', 'conn'],
    ['Connection is closed.', 'conn'],
    ['WRONGTYPE Operation against a key holding the wrong kind of value', 'other'],
  ])('%s -> %s', (msg, kind) => expect(classifyRedisError(new Error(msg))).toBe(kind));
});

describe('instrument', () => {
  it('times every command and counts failures by kind', async () => {
    const registry = new Registry();
    const m = new RedisMetrics(registry);
    const sent: string[] = [];
    const fake = { sendCommand: (c: { name: string }) => sent.push(c.name) };
    instrument(fake as never, m, 'test');
    const ok = Promise.resolve('OK');
    const bad = Promise.reject(new Error('Command timed out'));
    (fake.sendCommand as (c: unknown) => void)({ name: 'set', promise: ok });
    (fake.sendCommand as (c: unknown) => void)({ name: 'evalsha', promise: bad });
    await Promise.allSettled([ok, bad]);
    await new Promise((r) => setImmediate(r));
    expect(sent).toEqual(['set', 'evalsha']);
    const text = await registry.metrics();
    expect(text).toMatch(/ep_redis_command_duration_seconds_count\{client="test",command="set"\} 1/);
    expect(text).toMatch(/ep_redis_command_duration_seconds_count\{client="test",command="evalsha"\} 1/);
    expect(text).toMatch(/ep_redis_errors_total\{client="test",kind="timeout"\} 1/);
  });
});

describe('defineScripts', () => {
  it('defines prefixed commands and checks the key count', async () => {
    const defined: Record<string, unknown> = {};
    const calls: unknown[][] = [];
    const fake: Record<string, unknown> = {
      defineCommand: (name: string, def: unknown) => {
        defined[name] = def;
        fake[name] = (...a: unknown[]) => (calls.push(a), Promise.resolve(1));
      },
    };
    const s = defineScripts(fake as never, { bucket: { lua: 'return 1', numberOfKeys: 1 } });
    expect(defined).toEqual({ ep_bucket: { lua: 'return 1', numberOfKeys: 1, readOnly: undefined } });
    await expect(s.bucket(['k'], [1, 'a'])).resolves.toBe(1);
    expect(calls).toEqual([['k', 1, 'a']]);
    await expect(s.bucket([], [])).rejects.toThrow(/expected 1 keys/);
  });

  it('rejects names that are not identifiers', () => {
    expect(() => defineScripts({ defineCommand: () => undefined } as never, { 'a-b': { lua: '', numberOfKeys: 0 } })).toThrow(/Bad script name/);
  });
});
