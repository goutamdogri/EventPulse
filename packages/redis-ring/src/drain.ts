// The drain mover (Stage 6, step 5a, strategy `drain`): walk a draining node and move every key to its owner on the
// write ring, until the node is empty. Live traffic does its part meanwhile (prepareWrite moves a tenant's limiter
// keys on first touch, the cache reads the draining node on a miss), so the mover only has to catch the idle keys.
//
//   pass:   SCAN the node (COUNT batch); group keys by routing key; for each group: take on the node + restore on the
//           owner (move.ts), so a tenant's bucket and its sliding-log sequence move together
//   until:  DBSIZE = 0 twice in a row (a process still on the old epoch may write one more key after a pass), or
//           the deadline. The caller then removes the node from the ring (shard-migrator ring drain --remove).
//
// Run it only after every process applied the draining membership (wait > RING_POLL_MS): before that, a process
// still on the old epoch writes the node's keys back.
import type { Redis } from 'ioredis';
import { routingKeyOf } from '@eventpulse/redis';
import type { VersionedRing } from '@eventpulse/hashring';
import { moveKeys } from './move.js';
import type { MoveResult } from './move.js';

export interface DrainOptions {
  /** The node being drained and its client. */
  node: string;
  source: Redis;
  /** The ring keys move onto: its write ring must not contain the node. */
  ring: VersionedRing;
  clientOf: (node: string) => Redis;
  batch?: number;
  deadlineMs?: number;
  /** Pause between passes when keys remain (default 200 ms). */
  pauseMs?: number;
  onProgress?: (p: DrainProgress) => void;
}

export interface DrainProgress {
  pass: number;
  remaining: number;
  moved: number;
  present: number;
  absent: number;
  errors: number;
  byTarget: Record<string, number>;
}

export async function drainNode(o: DrainOptions): Promise<DrainProgress> {
  const writeNodes = o.ring.writeRing.nodeIds();
  if (writeNodes.includes(o.node)) throw new Error(`${o.node} is still on the write ring: drain it first (membership state draining)`);
  if (writeNodes.length === 0) throw new Error('no active node to move keys to');
  const deadline = Date.now() + (o.deadlineMs ?? 10 * 60_000);
  const p: DrainProgress = { pass: 0, remaining: await o.source.dbsize(), moved: 0, present: 0, absent: 0, errors: 0, byTarget: {} };
  let emptyPasses = 0;
  while (Date.now() < deadline) {
    p.pass++;
    let cursor = '0';
    do {
      const [next, keys] = await o.source.scan(cursor, 'COUNT', o.batch ?? 500);
      cursor = next;
      const groups = new Map<string, string[]>();
      for (const k of keys) {
        const rk = routingKeyOf(k);
        const g = groups.get(rk);
        if (g) g.push(k);
        else groups.set(rk, [k]);
      }
      for (const [rk, ks] of groups) {
        const target = o.ring.lookupForWrite(rk);
        try {
          const r: MoveResult = await moveKeys(o.source, o.clientOf(target), ks);
          p[r === 'migrated' ? 'moved' : r]++;
          if (r === 'migrated') p.byTarget[target] = (p.byTarget[target] ?? 0) + ks.length;
        } catch {
          p.errors++;
        }
      }
    } while (cursor !== '0');
    p.remaining = await o.source.dbsize();
    o.onProgress?.({ ...p, byTarget: { ...p.byTarget } });
    if (p.remaining === 0) {
      if (++emptyPasses >= 2) return p;
    } else emptyPasses = 0;
    await new Promise((r) => setTimeout(r, o.pauseMs ?? 200));
  }
  return p;
}
