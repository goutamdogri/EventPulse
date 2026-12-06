// metrics-lint (Stage 7 step 2a, S7-F8): the cardinality guard over running services.
//
//   node src/cli.ts [--profile local|cloud] [--budget N] [url ...]        (make metrics-lint)
//
// No url: the make-up ports (ingest 8000, admin 8020, relay 8021, sink 8030, processor 8040, query 8050,
// rule-engine 8060, notifier 8070, tenant-migrator 8100, partition-maint 8110); a port that does not answer is skipped
// (a service not started). Allow-list and forbidden labels: tools/metrics-lint/allowlist.json. Exit 1 on a violation.
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { lint } from './lint.ts';
import type { Allowlist, Profile } from './lint.ts';

const args = process.argv.slice(2);
const opt = (name: string) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 ? args.splice(i, 2)[1] : undefined;
};
const profile = (opt('profile') ?? 'local') as Profile;
if (profile !== 'local' && profile !== 'cloud') throw new Error('--profile must be local or cloud');
const allowlist: Allowlist = JSON.parse(readFileSync(resolve(import.meta.dirname, '../allowlist.json'), 'utf8'));
const budget = opt('budget');
if (budget) allowlist.seriesBudget = Number(budget);
const DEFAULT = [8000, 8020, 8021, 8030, 8040, 8050, 8060, 8070, 8100, 8110].map((p) => `http://localhost:${p}/metrics`);
const urls = args.length ? args : DEFAULT;

let failed = false;
let checked = 0;
for (const url of urls) {
  let text: string;
  try {
    const r = await fetch(url, { signal: AbortSignal.timeout(3_000) });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    text = await r.text();
  } catch (e) {
    if (args.length) {
      failed = true;
      console.log(`${url}: not reachable (${(e as Error).message})`);
    } else console.log(`${url}: skipped (not running)`);
    continue;
  }
  checked++;
  const service = /ep_build_info\{[^}]*service="([^"]+)"/.exec(text)?.[1] ?? url;
  const r = lint(text, allowlist, profile);
  const allowed = r.allowed.map((a) => `${a.metric}{${a.label}} ${a.values}/${a.cap}`).join(', ');
  console.log(`${service.padEnd(16)} ${String(r.series).padStart(5)} series (budget ${allowlist.seriesBudget})  ${r.violations.length ? 'FAIL' : 'ok'}${allowed ? `  allowed: ${allowed}` : ''}`);
  for (const v of r.violations) console.log(`    - ${v.detail}`);
  if (r.violations.length) failed = true;
}
if (checked === 0) {
  console.log('no service answered');
  failed = true;
}
console.log(failed ? `cardinality guard FAILED (profile ${profile})` : `cardinality guard ok (profile ${profile}, ${checked} service(s))`);
process.exit(failed ? 1 : 0);
