// Also read (Stage 7 config docs):
//   CFG_INVAL_PROBE_MS     how often the invalidation stream's health is probed (default 1000)
//   CFG_STALE_MAX_AGE_MS   serve a cached tenant config this stale at most when its origin fails (default 900000)
//   CFG_TTL_JITTER         tenant config TTL jitter fraction (default 0.2)

import { configError } from '@eventpulse/lifecycle';
type Env = Record<string, string | undefined>;

export interface InvalidatorEnvConfig {
  /** CFG_INVALIDATION=on (default) | off (TTL only: the lost-invalidation experiment). */
  enabled: boolean;
  /** CONFIG_TOPIC (default config.changed). */
  topic: string;
  /** CFG_INVAL_MAX_GAP_MS (30000). */
  maxGapMs: number;
  /** CFG_INVAL_PROBE_MS (1000). */
  probeIntervalMs: number;
}

const int = (env: Env, k: string, d: number, min: number) => {
  const raw = env[k];
  if (raw === undefined || raw === '') return d;
  const v = Number(raw);
  if (!Number.isInteger(v) || v < min) configError(`${k} must be an integer >= ${min}, got "${raw}"`);
  return v;
};

export function invalidatorConfigFromEnv(env: Env = process.env): InvalidatorEnvConfig {
  const mode = env.CFG_INVALIDATION || 'on';
  if (mode !== 'on' && mode !== 'off') configError(`CFG_INVALIDATION must be on or off, got "${mode}"`);
  return {
    enabled: mode === 'on',
    topic: env.CONFIG_TOPIC || 'config.changed',
    maxGapMs: int(env, 'CFG_INVAL_MAX_GAP_MS', 30_000, 1),
    probeIntervalMs: int(env, 'CFG_INVAL_PROBE_MS', 1_000, 10),
  };
}
