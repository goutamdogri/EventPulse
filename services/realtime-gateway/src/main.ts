// services/realtime-gateway (Stage 9): entry point. Config, logger, the Gateway, and the signals.
// Design: docs/plans/stage-9-server-build-plan.md; protocol: docs/realtime-protocol.md; HTTP :8120.

import { loadConfig } from './config.js';
import { Gateway } from './gateway.js';
import { createLogger } from './log.js';

let cfg;
try {
  cfg = loadConfig();
} catch (e) {
  console.error(`realtime-gateway: bad configuration: ${(e as Error).message}`);
  process.exit(2);
}
const log = createLogger(cfg.instanceId, cfg.logLevel);
const gw = new Gateway(cfg, log);

const onSignal = (signal: string) => {
  void gw.stop(signal).then(
    () => process.exit(0),
    (e) => {
      log.error('shutdown failed', { error: (e as Error).message });
      process.exit(1);
    },
  );
};
process.on('SIGTERM', () => onSignal('SIGTERM'));
process.on('SIGINT', () => onSignal('SIGINT'));
process.on('unhandledRejection', (e) => log.error('unhandled rejection', { error: String(e) }));

gw.start().then(
  async () => {
    // Step 0: ready as soon as it listens (warm-up is a no-op until step 2).
    const r = await gw.readiness.evaluate();
    gw.metrics.ready.set(r.ready ? 1 : 0);
  },
  (e) => {
    log.error('failed to start', { error: (e as Error).message });
    process.exit(1);
  },
);
