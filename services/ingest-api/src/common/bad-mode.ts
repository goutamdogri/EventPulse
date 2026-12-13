import type { IncomingMessage, ServerResponse } from 'node:http';

/**
 * Stage 7 step 7b (S7-F7, the rollback drill): deliberately bad builds of ingest-api, used to prove that the deploy
 * pipeline detects a bad version and rolls it back. The mode comes from EP_BAD_MODE, which only the `bad` stage of
 * deploy/docker/Dockerfile.node sets (build arg BAD_MODE). Release images are built from another stage and never
 * contain it. scripts/k8s/images.sh tags these builds `...-bad-<mode>` and refuses to push them anywhere but the
 * local k3d registry.
 *
 *   crashloop  exits at start, after the configuration is validated: the new pods never become Ready
 *   notready   runs, but /readyz never reports ready: the rollout stalls (maxUnavailable 0 keeps the old pods)
 *   slow       adds BAD_SLOW_MS (default 80) ms to every POST /v1/events: the bake's latency check catches it
 *   errors     answers BAD_ERROR_RATIO (default 0.05) of POST /v1/events with 500: the bake's error check catches it
 *   leak       keeps BAD_LEAK_BYTES (default 2048) bytes per POST /v1/events forever: a slow heap growth that a short
 *              bake does NOT catch (documented, and used later by experiment I7)
 */
export const BAD_MODES = ['crashloop', 'notready', 'slow', 'errors', 'leak'] as const;
export type BadMode = (typeof BAD_MODES)[number];

export interface BadModeConfig {
  mode: BadMode;
  slowMs: number;
  errorRatio: number;
  leakBytes: number;
}

const num = (v: string | undefined, d: number): number => {
  const n = Number(v);
  return v !== undefined && v !== '' && Number.isFinite(n) && n >= 0 ? n : d;
};

/** The bad mode of this build, or undefined for a normal build. An unknown mode is an error (a typo must not pass). */
export function badModeFrom(env: NodeJS.ProcessEnv = process.env): BadModeConfig | undefined {
  const raw = (env.EP_BAD_MODE ?? '').trim();
  if (raw === '') return undefined;
  if (!(BAD_MODES as readonly string[]).includes(raw)) throw new Error(`EP_BAD_MODE=${raw} is not one of ${BAD_MODES.join(', ')}`);
  return {
    mode: raw as BadMode,
    slowMs: num(env.BAD_SLOW_MS, 80),
    errorRatio: Math.min(1, num(env.BAD_ERROR_RATIO, 0.05)),
    leakBytes: num(env.BAD_LEAK_BYTES, 2048),
  };
}

const isIngest = (req: IncomingMessage): boolean => req.method === 'POST' && (req.url ?? '').split('?')[0] === '/v1/events';

/**
 * Express middleware for slow / errors / leak (a no-op for the other modes). Mounted after the metrics middleware, so
 * the injected latency and 500s are what the SLIs (and the bake) see.
 */
export function badModeMiddleware(cfg: BadModeConfig, random: () => number = Math.random) {
  const kept: Buffer[] = [];
  const handler = (req: IncomingMessage, res: ServerResponse, next: () => void): void => {
    if (!isIngest(req)) return next();
    switch (cfg.mode) {
      case 'slow':
        setTimeout(next, cfg.slowMs);
        return;
      case 'errors':
        if (random() < cfg.errorRatio) {
          res.statusCode = 500;
          res.setHeader('content-type', 'application/json');
          res.end(JSON.stringify({ error: 'internal_error', message: 'EP_BAD_MODE=errors (rollback drill)' }));
          return;
        }
        return next();
      case 'leak':
        kept.push(Buffer.alloc(cfg.leakBytes, 1));
        return next();
      default:
        return next();
    }
  };
  return Object.assign(handler, { kept });
}
