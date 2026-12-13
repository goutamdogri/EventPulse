// make rollout-config-check [ENVS="local cloud-test"] (also step 5 of make k8s-validate): the rules of
// src/config-check.ts against the rendered environments (.run/k8s/validate/<env>.yaml, written by k8s-validate's
// helmfile template; rendered here when missing). Exit 1 on any broken rule.
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseAllDocuments } from 'yaml';
import { check, DEFAULT_OPTIONS } from './config-check.ts';

const ROOT = resolve(import.meta.dirname, '../../..');
const envs = (process.env.ENVS || process.argv.slice(2).join(' ') || 'local ci cloud-test demo').split(/\s+/).filter(Boolean);
const dnsTtlS = Number(process.env.DNS_TTL_S ?? DEFAULT_OPTIONS.dnsTtlS);
let bad = 0;
for (const env of envs) {
  const file = resolve(ROOT, `.run/k8s/validate/${env}.yaml`);
  if (!existsSync(file) || process.env.RENDER === '1') {
    mkdirSync(resolve(ROOT, '.run/k8s/validate'), { recursive: true });
    const out = execFileSync('helmfile', ['-f', 'deploy/helmfile.yaml.gotmpl', '-e', env, 'template', '--skip-deps'], { cwd: ROOT, env: { ...process.env, EP_IMAGE_TAG: 'sha-validate' }, maxBuffer: 256 * 1024 * 1024, encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] });
    writeFileSync(file, out);
  }
  const docs = parseAllDocuments(readFileSync(file, 'utf8')).map((d) => d.toJS()).filter(Boolean);
  const findings = check(docs, { ...DEFAULT_OPTIONS, dnsTtlS });
  const broken = findings.filter((f) => !f.ok);
  bad += broken.length;
  console.log(`[rollout-config-check] ${env}: ${findings.length - broken.length}/${findings.length} rules hold`);
  for (const f of process.env.VERBOSE === '1' ? findings : broken) console.log(`  ${f.ok ? 'ok  ' : 'FAIL'} ${f.rule.padEnd(15)} ${f.subject.padEnd(28)} ${f.detail}`);
}
process.exit(bad > 0 ? 1 : 0);
