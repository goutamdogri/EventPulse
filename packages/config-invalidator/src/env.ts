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
  if (!Number.isInteger(v) || v < min) throw new Error(`${k} must be an integer >= ${min}, got "${raw}"`);
  return v;
};

export function invalidatorConfigFromEnv(env: Env = process.env): InvalidatorEnvConfig {
  const mode = env.CFG_INVALIDATION || 'on';
  if (mode !== 'on' && mode !== 'off') throw new Error(`CFG_INVALIDATION must be on or off, got "${mode}"`);
  return {
    enabled: mode === 'on',
    topic: env.CONFIG_TOPIC || 'config.changed',
    maxGapMs: int(env, 'CFG_INVAL_MAX_GAP_MS', 30_000, 1),
    probeIntervalMs: int(env, 'CFG_INVAL_PROBE_MS', 1_000, 10),
  };
}
