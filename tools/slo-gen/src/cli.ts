// slo-gen CLI (Stage 7 steps 4a / 4b). From the repo root, or anywhere (paths are resolved from the repo):
//
//   node tools/slo-gen/src/cli.ts generate                     rules/slo.generated.yml, docs/slo.md and docs/alerts.md tables
//   node tools/slo-gen/src/cli.ts generate --profile test --out <file>   the same rules with every window / 60 (live checks)
//   node tools/slo-gen/src/cli.ts check                        exit 1 when a generated file is stale, or a page lacks a
//                                                              runbook with the required sections (CI: make slo-check)
import { existsSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { alertsOf, alertsTable, checkRunbooks } from './inventory.ts';
import { RULES_HEADER, alertTable, generateRules, loadSloFile, renderRules, sloTable, splice } from './slo.ts';

const REPO = resolve(dirname(fileURLToPath(import.meta.url)), '../../..');
const SLO_FILE = join(REPO, 'deploy/observability/slo.yaml');
const RULES_DIR = join(REPO, 'deploy/observability/rules');
const GENERATED = join(RULES_DIR, 'slo.generated.yml');
const SLO_DOC = join(REPO, 'docs/slo.md');
const ALERTS_DOC = join(REPO, 'docs/alerts.md');

const args = process.argv.slice(2);
const arg = (n: string) => { const i = args.indexOf(`--${n}`); return i >= 0 ? args[i + 1] : undefined; };
const read = (p: string) => readFileSync(p, 'utf8');

/** Every output file and its expected content, from the current sources. */
function render(): Array<{ path: string; content: string }> {
  const f = loadSloFile(read(SLO_FILE));
  const rules = renderRules(generateRules(f), RULES_HEADER);
  // the inventory reads every rule file, the generated one as it is about to be written
  const names = [...new Set([...readdirSync(RULES_DIR).filter((n) => /\.ya?ml$/.test(n)), 'slo.generated.yml'])].sort(); // the generated file even before its first write
  const alerts = names.flatMap((n) => alertsOf(`rules/${n}`, n === 'slo.generated.yml' ? rules : read(join(RULES_DIR, n))));
  let slo = read(SLO_DOC);
  slo = splice(slo, 'slo-table', sloTable(f));
  slo = splice(slo, 'alert-table', alertTable(f));
  const inv = splice(read(ALERTS_DOC), 'alert-inventory', alertsTable(alerts));
  return [{ path: GENERATED, content: rules }, { path: SLO_DOC, content: slo }, { path: ALERTS_DOC, content: inv }];
}

function allAlerts() {
  return readdirSync(RULES_DIR).filter((n) => /\.ya?ml$/.test(n)).sort().flatMap((n) => alertsOf(`rules/${n}`, read(join(RULES_DIR, n))));
}

function runbookProblems() {
  return checkRunbooks(allAlerts(), (p) => (existsSync(join(REPO, p)) ? read(join(REPO, p)) : null));
}

const cmd = args[0];
if (cmd === 'generate') {
  if (arg('profile') === 'test') {
    const out = arg('out');
    if (!out) throw new Error('--profile test needs --out <file> (never the committed rules)');
    const header = `${RULES_HEADER}\n# TEST PROFILE: every window divided by 60 (1h -> 1m, 5m -> 5s); for live alert checks only, never deployed.`;
    writeFileSync(resolve(out), renderRules(generateRules(loadSloFile(read(SLO_FILE)), { divisor: 60 }), header));
    console.log(`wrote ${out} (test profile)`);
  } else {
    for (const o of render()) writeFileSync(o.path, o.content);
    console.log(`wrote ${GENERATED.replace(`${REPO}/`, '')}, docs/slo.md and docs/alerts.md tables`);
  }
} else if (cmd === 'check') {
  let failed = 0;
  for (const o of render()) {
    if (!existsSync(o.path) || read(o.path) !== o.content) { console.error(`STALE ${o.path.replace(`${REPO}/`, '')}: run make slo-gen and commit the result`); failed++; }
  }
  const problems = runbookProblems();
  for (const p of problems) console.error(`RUNBOOK ${p.alert}: ${p.problem}`);
  const alerts = allAlerts();
  console.log(`${alerts.length} alerts (${alerts.filter((a) => a.severity === 'page').length} pages), ${problems.length} runbook problem(s), ${failed} stale file(s)`);
  process.exit(failed || problems.length ? 1 : 0);
} else {
  console.error('usage: node tools/slo-gen/src/cli.ts generate [--profile test --out file] | check');
  process.exit(2);
}
