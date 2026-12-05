// Which Redis a key goes to (Stage 6, step 5a, S6-F5). The limiter and the cache L2 talk to a RedisRouter instead
// of one client: SingleRedis is the Stage 5 setup (one client for every key), RingRedis (packages/redis-ring) picks
// a node of a consistent-hash ring by the key's ROUTING KEY.
//
// Routing key (routingKeyOf):
//   rl:tb:{acme}            -> acme          the {hash tag}, as Redis Cluster does: every key of a tenant's limiter
//   rl:sl:{acme}:seq        -> acme          state (bucket, sliding-log sequence, lease) lands on one node
//   cfg:acme                -> cfg:acme      no tag: the whole key ...
//   ver:cfg:acme            -> cfg:acme      ... minus the cache's own prefixes, so an entry, its version guard and
//   lock:cfg:acme           -> cfg:acme      its single-flight lease are always on the same node
//
// The same function serves live traffic and the drain mover (which only sees raw keys from SCAN), so they always
// agree on where a key belongs.
import type { Redis } from 'ioredis';
import type { ScriptDef, ScriptFn } from './scripts.js';
import { defineScripts } from './scripts.js';

const CACHE_PREFIXES = ['ver:', 'lock:'];

/** The part of a Redis key that picks its node: the {tag} content when there is a non-empty one, else the key. */
export function routingKeyOf(redisKey: string): string {
  const open = redisKey.indexOf('{');
  if (open >= 0) {
    const close = redisKey.indexOf('}', open + 1);
    if (close > open + 1) return redisKey.slice(open + 1, close);
  }
  for (const p of CACHE_PREFIXES) if (redisKey.startsWith(p)) return redisKey.slice(p.length);
  return redisKey;
}

/** A node and its client. */
export interface RoutedClient {
  node: string;
  client: Redis;
}

export interface RedisRouter {
  /** Ring id (limiter, cache) or "single". */
  readonly name: string;
  /** The node that owns routingKey now: every read and write goes there. */
  clientFor(routingKey: string): Redis;
  nodeFor(routingKey: string): string;
  /**
   * Where routingKey's state may still live, when that is another node: the owner under the previous membership
   * during a reshard window, or the draining node that owns it on the read ring. null otherwise, and always null
   * under the `immediate` strategy (nothing is read from the old owner).
   */
  previousFor(routingKey: string): RoutedClient | null;
  /**
   * Every node that may hold routingKey during a reshard window (current first): an invalidation deletes on all of
   * them, whatever the strategy, so a dual read (or a membership rolled back) cannot resurrect a stale entry.
   */
  ownersFor(routingKey: string): RoutedClient[];
  /**
   * Before the first write of routingKey after its owner changed: move its keys (`keys()`, only called then) from
   * the previous owner (dual-read, drain). undefined when there is nothing to do (the hot path does not await).
   * Never rejects.
   */
  prepareWrite(routingKey: string, keys: () => readonly string[]): Promise<void> | undefined;
  /** One word for /readyz and /debug: ready when every node's client is ready. */
  status(): string;
}

/** The Stage 5 setup: one client for every key. */
export class SingleRedis implements RedisRouter {
  readonly name = 'single';
  constructor(readonly client: Redis, readonly node = 'single') {}
  clientFor(): Redis {
    return this.client;
  }
  nodeFor(): string {
    return this.node;
  }
  previousFor(): null {
    return null;
  }
  ownersFor(): RoutedClient[] {
    return [{ node: this.node, client: this.client }];
  }
  prepareWrite(): undefined {
    return undefined;
  }
  status(): string {
    return this.client.status;
  }
}

/** A plain client becomes a SingleRedis; a router is returned as is. */
export function asRouter(r: Redis | RedisRouter): RedisRouter {
  return typeof (r as RedisRouter).clientFor === 'function' ? (r as RedisRouter) : new SingleRedis(r as Redis);
}

const perClient = new WeakMap<Redis, Map<string, ScriptFn>>();

/**
 * The script `name` defined on `client`, defined on first use (one defineCommand per client and script). A ring
 * defines its scripts on each node as traffic reaches it; NOSCRIPT after a node restart is handled by defineCommand.
 */
export function scriptOn(client: Redis, name: string, def: ScriptDef): ScriptFn {
  let m = perClient.get(client);
  if (!m) perClient.set(client, (m = new Map()));
  let fn = m.get(name);
  if (!fn) m.set(name, (fn = defineScripts(client, { [name]: def })[name]));
  return fn;
}
