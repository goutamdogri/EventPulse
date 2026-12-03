// The Lua sources (packages/ratelimit/lua/*.lua), read once. The TEST variant is built from the same source with the
// lines tagged `--@TEST ` enabled: it honours ARGV[4] = now (ms) instead of Redis TIME, and keeps keys alive for an
// extra hour so test time and wall time can differ. Production code never loads it.
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import type { ScriptDef } from '@eventpulse/redis';
import type { LimiterKind } from './types.js';

const LUA_DIR = resolve(import.meta.dirname, '../lua');

export const SCRIPT_FILES: Record<LimiterKind, { file: string; numberOfKeys: number }> = {
  token: { file: 'token_bucket', numberOfKeys: 1 },
  fixed: { file: 'fixed_window', numberOfKeys: 1 },
  sliding: { file: 'sliding_window', numberOfKeys: 1 },
  'sliding-log': { file: 'sliding_log', numberOfKeys: 2 },
  lease: { file: 'lease', numberOfKeys: 1 },
};

const cache = new Map<string, string>();

export function luaSource(algorithm: LimiterKind, variant: 'prod' | 'test' = 'prod'): string {
  const k = `${algorithm}:${variant}`;
  let s = cache.get(k);
  if (s === undefined) {
    const src = readFileSync(resolve(LUA_DIR, `${SCRIPT_FILES[algorithm].file}.lua`), 'utf8');
    s = variant === 'test' ? src.replaceAll('--@TEST ', '') : src;
    cache.set(k, s);
  }
  return s;
}

export function scriptDef(algorithm: LimiterKind, variant: 'prod' | 'test' = 'prod'): ScriptDef {
  return { lua: luaSource(algorithm, variant), numberOfKeys: SCRIPT_FILES[algorithm].numberOfKeys };
}
