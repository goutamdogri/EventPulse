// tools/demo (Stage 9 step 10, S9-F10): the demo seed and the scripted scenarios for the recorded video.
//
//   demo seed [--new-keys] [--spike-threshold 20000]  tenants, limits, keys (.run/demo/keys.env), endpoint, rules
//   demo run <scenario> [--chaos broker|processor|gateway|clickhouse-slow] [--duration 300s] [--flood] [--short]
//            [--spike-x 100] [--dry-run]           steady | spike | noisy | chaos | full
//   demo smoke                                     every scenario (and every chaos kind) with 15 s phases, then the
//                                                  health check; exit 1 when one fails or leaves the system unhealthy
//
// Env: ADMIN_URL (http://localhost:8020) + ADMIN_API_KEY (services/admin-api/.env), INGEST_URL (http://localhost:8000),
// WEBHOOK_URL (http://localhost:8090/demo), TOXI_URL (http://localhost:8474), GRAFANA_URL (http://localhost:3000),
// GRAFANA_TOKEN (optional: annotations). Make targets: make demo-seed, make demo SCENARIO=..., make demo-smoke.

import { randomBytes } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { LocalActions, REPO } from './actions.ts';
import { runScenario } from './runner.ts';
import { CHAOS_KINDS, SCENARIOS, buildScenario } from './scenarios.ts';
import type { ChaosKind, ScenarioName, ScenarioOptions } from './scenarios.ts';
import { formatKeys, parseKeys, seed } from './seed.ts';

const KEYS_FILE = resolve(REPO, '.run/demo/keys.env');
const envFile = (p: string): Record<string, string> => {
  if (!existsSync(p)) return {};
  const out: Record<string, string> = {};
  for (const l of readFileSync(p, 'utf8').split('\n')) {
    const m = /^([A-Z0-9_]+)=(.*)$/.exec(l.trim());
    if (m) out[m[1]!] = m[2]!;
  }
  return out;
};
const keys = () => (existsSync(KEYS_FILE) ? parseKeys(readFileSync(KEYS_FILE, 'utf8')) : {});
const die = (s: string): never => {
  process.stderr.write(`demo: ${s}\n`);
  process.exit(2);
};

async function cmdSeed(newKeys: boolean, spikeThreshold?: number) {
  const admin = envFile(resolve(REPO, 'services/admin-api/.env'));
  const url = process.env.ADMIN_URL ?? `http://localhost:${admin.PORT || 8020}`;
  const token = process.env.ADMIN_API_KEY ?? admin.ADMIN_API_KEY ?? die('ADMIN_API_KEY (services/admin-api/.env) is required');
  const client = {
    async call(method: string, path: string, body?: unknown) {
      const r = await fetch(`${url}${path}`, { method, headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(10_000) });
      return { status: r.status, body: await r.json().catch(() => null) };
    },
  };
  const r = await seed(client, keys(), { newKeys, webhookUrl: process.env.WEBHOOK_URL, spikeThreshold });
  mkdirSync(resolve(REPO, '.run/demo'), { recursive: true });
  writeFileSync(KEYS_FILE, formatKeys(r.keys), { mode: 0o600 });
  process.stdout.write(
    `seeded ${Object.keys(r.keys).length} tenants (new keys: ${r.created.keys.join(', ') || 'none'}; endpoints created: ${r.created.endpoints.length}; rules created ${r.created.rules.length}, updated ${r.updated.rules.length}); keys in .run/demo/keys.env\n`,
  );
}

function options(v: Record<string, string | boolean | undefined>): ScenarioOptions {
  const o: ScenarioOptions = { short: Boolean(v.short), flood: Boolean(v.flood) };
  if (v.chaos) {
    if (!(CHAOS_KINDS as readonly string[]).includes(v.chaos as string)) die(`--chaos must be one of ${CHAOS_KINDS.join(', ')}`);
    o.chaos = v.chaos as ChaosKind;
  }
  if (v.duration) {
    const m = /^(\d+)(s|m)?$/.exec(v.duration as string) ?? die('--duration like 300s or 5m');
    o.durationS = Number(m[1]) * (m[2] === 'm' ? 60 : 1);
  }
  if (v['spike-x']) o.spikeX = Number(v['spike-x']);
  return o;
}

async function cmdRun(names: { name: ScenarioName; o: ScenarioOptions }[], dryRun: boolean, checkHealth: boolean): Promise<number> {
  const k = keys();
  if (!dryRun && Object.keys(k).length === 0) die('no keys: run make demo-seed first');
  let failed = 0;
  for (const { name, o } of names) {
    const runId = randomBytes(4).toString('hex');
    const outDir = resolve(REPO, '.run/demo', `${name}${o.chaos ? `-${o.chaos}` : ''}-${runId}`);
    const a = new LocalActions({ keys: k, ingestUrl: process.env.INGEST_URL, toxiUrl: process.env.TOXI_URL, grafanaUrl: process.env.GRAFANA_URL, grafanaToken: process.env.GRAFANA_TOKEN, outDir });
    const ctl = new AbortController();
    const onInt = () => {
      a.aborting = true;
      a.log('Ctrl-C: stopping, cleaning up');
      ctl.abort();
    };
    process.once('SIGINT', onInt);
    const r = await runScenario(buildScenario(name, o), a, { dryRun, runId, signal: ctl.signal, checkHealth });
    process.removeListener('SIGINT', onInt);
    if (r.aborted) return 130;
    if ((r.audit !== null && r.audit !== 0) || r.problems.length) failed++;
  }
  return failed ? 1 : 0;
}

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    'new-keys': { type: 'boolean' },
    'spike-threshold': { type: 'string' },
    chaos: { type: 'string' },
    duration: { type: 'string' },
    flood: { type: 'boolean' },
    short: { type: 'boolean' },
    'spike-x': { type: 'string' },
    'dry-run': { type: 'boolean' },
  },
});
const [cmd, arg] = positionals;
if (cmd === 'seed') await cmdSeed(Boolean(values['new-keys']), values['spike-threshold'] ? Number(values['spike-threshold']) : undefined);
else if (cmd === 'run') {
  if (!(SCENARIOS as readonly string[]).includes(arg ?? '')) die(`scenario must be one of ${SCENARIOS.join(', ')}`);
  process.exitCode = await cmdRun([{ name: arg as ScenarioName, o: options(values) }], Boolean(values['dry-run']), false);
} else if (cmd === 'smoke') {
  const list: { name: ScenarioName; o: ScenarioOptions }[] = [];
  for (const n of SCENARIOS) {
    if (n === 'chaos') for (const c of CHAOS_KINDS) list.push({ name: n, o: { short: true, chaos: c } });
    else list.push({ name: n, o: { short: true, spikeX: Number(values['spike-x'] ?? 10) } });
  }
  process.exitCode = await cmdRun(list, Boolean(values['dry-run']), true);
} else die('usage: demo seed [--new-keys] | demo run <scenario> [...] | demo smoke [--dry-run]');
