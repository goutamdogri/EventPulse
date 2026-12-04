// webhook-sim (S5-F8): node src/cli.ts [--port 8090] [--mode ok]   (make webhook-sim)
// Modes are switched at runtime: curl -XPOST localhost:8090/_control -d '{"mode":"status:503","path":"/hook/a"}'
// Signatures (S5-F9): --secrets whsec_a,whsec_b (or WEBHOOK_SIM_SECRETS), or POST /_control {secrets, path?}
// Deliveries and dedup stats: curl localhost:8090/_received[?path=/hook/a]; clear: curl -XDELETE localhost:8090/_received
import { describeMode, parseMode, startSim } from './sim.ts';

const args = process.argv.slice(2);
const arg = (name: string) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 ? args[i + 1] : undefined;
};
const port = Number(arg('port') ?? process.env.WEBHOOK_SIM_PORT ?? 8090);
const mode = parseMode(arg('mode') ?? process.env.WEBHOOK_SIM_MODE ?? 'ok');
const secrets = (arg('secrets') ?? process.env.WEBHOOK_SIM_SECRETS ?? '').split(',').map((s) => s.trim()).filter(Boolean);
const sim = await startSim({ port, defaultMode: mode, secrets });
console.log(`webhook-sim listening on :${sim.port}, default mode ${describeMode(mode)}, ${secrets.length ? `verifying signatures with ${secrets.length} secret(s)` : 'signatures unchecked'} (POST /_control {mode, path?}, GET /_received)`);
for (const s of ['SIGINT', 'SIGTERM'] as const) {
  process.on(s, () => {
    void sim.close().then(() => process.exit(0));
  });
}
