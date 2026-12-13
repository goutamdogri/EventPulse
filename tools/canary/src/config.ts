// tools/canary configuration (Stage 7 steps 4a / 4b, S7-F9). Two modes, one program:
//
//   MODE=canary   (default PORT 8120) "zero acknowledged events lost", continuously
//     INGEST_URL              where events go: Envoy from step 5, ingest-api until then (default http://localhost:8000)
//     CANARY_API_KEY          the canary tenant's key (secret; CANARY_API_KEY_FILE works too)
//     CANARY_TENANT           that tenant's id, for the ClickHouse check (default __canary)
//     CANARY_INTERVAL_MS      one event every ... (default 5000)
//     CANARY_GRACE_MS         an acknowledged event not in ClickHouse after this is LOST (default 60000)
//     CANARY_MAX_PENDING      acknowledged events awaiting verification, at most (default 2000; past it, new events wait)
//     CLICKHOUSE_URL / CLICKHOUSE_USER / CLICKHOUSE_PASSWORD / CLICKHOUSE_DB   a read-only user (default
//                             http://localhost:8123, eventpulse_reader, -, eventpulse)
//   MODE=deadman  (default PORT 8121) watches the watchers: Alertmanager sends the always-firing Watchdog alert here
//                 (POST /heartbeat) every minute; when it stops, the alarm goes out on a path that needs neither
//                 Prometheus nor Alertmanager
//     DEADMAN_SILENCE_MS      no heartbeat for this long = alarm (default 180000)
//     DEADMAN_CHECK_MS        how often the silence is checked (default 10000)
//     DEADMAN_ALERT_URL       where the alarm (and its resolution) is POSTed (locally webhook-sim /alerts/deadman; in the
//                             cloud an external heartbeat service); empty = the error log line only
import { configError } from '@eventpulse/lifecycle';

export type Mode = 'canary' | 'deadman';

export interface CanaryConfig {
  mode: Mode;
  port: number;
  canary: {
    ingestUrl: string;
    apiKey: string;
    tenant: string;
    intervalMs: number;
    graceMs: number;
    maxPending: number;
    clickhouse: { url: string; user: string; password: string; db: string };
  };
  deadman: { silenceMs: number; checkMs: number; alertUrl: string };
}

type Env = Record<string, string | undefined>;

function int(env: Env, k: string, d: number, min: number): number {
  const raw = env[k];
  if (raw === undefined || raw === '') return d;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min) configError(`${k} must be an integer >= ${min}, got "${raw}"`);
  return n;
}

export function loadConfig(env: Env = process.env): CanaryConfig {
  const mode = (env.MODE || 'canary') as Mode;
  if (mode !== 'canary' && mode !== 'deadman') configError(`MODE must be canary or deadman, got "${env.MODE}"`);
  const apiKey = env.CANARY_API_KEY ?? '';
  if (mode === 'canary' && !apiKey) configError('CANARY_API_KEY is required in MODE=canary (the canary tenant\'s key)');
  return {
    mode,
    port: int(env, 'PORT', mode === 'canary' ? 8120 : 8121, 1),
    canary: {
      ingestUrl: (env.INGEST_URL || 'http://localhost:8000').replace(/\/$/, ''),
      apiKey,
      tenant: env.CANARY_TENANT || '__canary',
      intervalMs: int(env, 'CANARY_INTERVAL_MS', 5_000, 100),
      graceMs: int(env, 'CANARY_GRACE_MS', 60_000, 1_000),
      maxPending: int(env, 'CANARY_MAX_PENDING', 2_000, 1),
      clickhouse: {
        url: (env.CLICKHOUSE_URL || 'http://localhost:8123').replace(/\/$/, ''),
        user: env.CLICKHOUSE_USER || 'eventpulse_reader',
        password: env.CLICKHOUSE_PASSWORD ?? '',
        db: env.CLICKHOUSE_DB || 'eventpulse',
      },
    },
    deadman: {
      silenceMs: int(env, 'DEADMAN_SILENCE_MS', 180_000, 1_000),
      checkMs: int(env, 'DEADMAN_CHECK_MS', 10_000, 100),
      alertUrl: env.DEADMAN_ALERT_URL ?? '',
    },
  };
}
