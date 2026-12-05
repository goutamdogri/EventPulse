// Moving keys between ring nodes (Stage 6, step 5a): the limiter's first-touch migration and the drain mover.
//
//   take     on the OLD node, in one MULTI: DUMP, PTTL and DEL of every key. Atomic there: no request on that node
//            can change the state between the copy and the delete (a process still on the old epoch that writes
//            after the take starts a new key, which is the bounded membership-skew case).
//   restore  on the NEW node: RESTORE without REPLACE, with the remaining TTL. BUSYKEY = the new owner already has
//            state (another process moved it first, or created it): its state wins, the taken copy is dropped.
//
// A failure after the take loses that state: the tenant starts with a full bucket (or a cold cache key), the same
// outcome as the `immediate` strategy, counted as an error by the caller. Never a double state on two nodes.
import type { Redis } from 'ioredis';

export type MoveResult = 'migrated' | 'present' | 'absent';

interface Taken {
  key: string;
  dump: Buffer;
  ttlMs: number;
}

export async function takeKeys(from: Redis, keys: readonly string[]): Promise<Taken[]> {
  if (keys.length === 0) return [];
  const tx = from.multi();
  for (const k of keys) tx.dumpBuffer(k).pttl(k).del(k);
  const res = await tx.exec();
  if (!res) throw new Error('MULTI aborted');
  const out: Taken[] = [];
  for (let i = 0; i < keys.length; i++) {
    const [e1, dump] = res[3 * i];
    const [e2, ttl] = res[3 * i + 1];
    if (e1) throw e1;
    if (e2) throw e2;
    if (dump === null) continue;
    const t = Number(ttl);
    if (t === -2) continue; // expired between the two commands (cannot happen inside MULTI, kept for safety)
    out.push({ key: keys[i], dump: dump as Buffer, ttlMs: t > 0 ? t : 0 });
  }
  return out;
}

export async function restoreKeys(to: Redis, taken: readonly Taken[]): Promise<MoveResult> {
  if (taken.length === 0) return 'absent';
  const p = to.pipeline();
  for (const t of taken) p.restore(t.key, t.ttlMs, t.dump);
  const res = (await p.exec()) ?? [];
  let restored = 0;
  let busy = 0;
  for (const [e] of res) {
    if (!e) restored++;
    else if (/BUSYKEY/.test(e.message)) busy++;
    else throw e;
  }
  return restored > 0 ? 'migrated' : busy > 0 ? 'present' : 'absent';
}

/** take on `from`, restore on `to`. */
export async function moveKeys(from: Redis, to: Redis, keys: readonly string[]): Promise<MoveResult> {
  return restoreKeys(to, await takeKeys(from, keys));
}
