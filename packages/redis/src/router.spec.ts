import { SingleRedis, asRouter, routingKeyOf } from './router.js';
import type { Redis } from 'ioredis';

describe('routingKeyOf', () => {
  it.each([
    ['rl:tb:{acme}', 'acme'],
    ['rl:sl:{acme}:seq', 'acme'],
    ['rl:tb:{act:acme}', 'act:acme'],
    ['cfg:acme', 'cfg:acme'],
    ['ver:cfg:acme', 'cfg:acme'],
    ['lock:cfg:acme', 'cfg:acme'],
    ['key:0f3a', 'key:0f3a'],
    ['ver:key:0f3a', 'key:0f3a'],
    ['a{}b', 'a{}b'], // empty tag: the whole key (Redis Cluster rule)
    ['a{b', 'a{b'], // no closing brace
    ['x{a}y{b}', 'a'], // the first tag only
    ['{}{b}', '{}{b}'], // first { then first }: empty -> whole key
    ['', ''],
  ])('%s -> %s', (k, rk) => {
    expect(routingKeyOf(k)).toBe(rk);
  });

  it('an entry, its version guard and its lease route together', () => {
    const name = 'cfg';
    const key = 'tenant_42';
    expect(new Set([routingKeyOf(`${name}:${key}`), routingKeyOf(`ver:${name}:${key}`), routingKeyOf(`lock:${name}:${key}`)]).size).toBe(1);
  });
});

describe('SingleRedis', () => {
  const client = { status: 'ready' } as unknown as Redis;
  it('routes every key to its one client and never reshards', () => {
    const r = new SingleRedis(client);
    expect(r.clientFor('a')).toBe(client);
    expect(r.previousFor()).toBeNull();
    expect(r.prepareWrite()).toBeUndefined();
    expect(r.ownersFor()).toEqual([{ node: 'single', client }]);
    expect(r.status()).toBe('ready');
  });
  it('asRouter wraps a client and passes a router through', () => {
    const r = new SingleRedis(client);
    expect(asRouter(r)).toBe(r);
    expect(asRouter(client)).toBeInstanceOf(SingleRedis);
  });
});
