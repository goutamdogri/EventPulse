// Lua scripts as typed functions (Stage 5, step 0).
//
// defineCommand gives EVALSHA with a transparent EVAL on NOSCRIPT. That matters after a Sentinel failover: the
// script cache is per node and is NOT replicated, so the new primary answers NOSCRIPT to the first EVALSHA. It also
// covers SCRIPT FLUSH and a restarted node. Scripts must therefore be self-contained and deterministic in their
// effects (Redis >= 5 replicates script effects, so redis.call('TIME') inside a script is fine).

import type { Redis } from 'ioredis';

export interface ScriptDef {
  lua: string;
  numberOfKeys: number;
  /** Read-only scripts may run on replicas (EVALSHA_RO); none do today. */
  readOnly?: boolean;
}

export type ScriptArg = string | number | Buffer;
export type ScriptFn = (keys: readonly ScriptArg[], args: readonly ScriptArg[]) => Promise<unknown>;

/**
 * Define the scripts on this client and return them as functions. Command names are prefixed (`ep_`) so they can
 * never shadow a real Redis command.
 */
export function defineScripts<T extends Record<string, ScriptDef>>(client: Redis, defs: T): { [K in keyof T]: ScriptFn } {
  const out = {} as { [K in keyof T]: ScriptFn };
  for (const [name, def] of Object.entries(defs) as [keyof T & string, ScriptDef][]) {
    if (!/^[a-zA-Z][a-zA-Z0-9_]*$/.test(name)) throw new Error(`Bad script name "${name}"`);
    const cmd = `ep_${name}`;
    client.defineCommand(cmd, { lua: def.lua, numberOfKeys: def.numberOfKeys, readOnly: def.readOnly });
    out[name] = (keys, args) => {
      if (keys.length !== def.numberOfKeys) return Promise.reject(new Error(`script ${name}: expected ${def.numberOfKeys} keys, got ${keys.length}`));
      return (client as unknown as Record<string, (...a: ScriptArg[]) => Promise<unknown>>)[cmd](...keys, ...args);
    };
  }
  return out;
}
