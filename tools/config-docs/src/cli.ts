// config-docs (Stage 7 step 1b, S7-F1): services/<name>/CONFIG.md, generated so the docs cannot drift.
//
//   node src/cli.ts            write every services/<name>/CONFIG.md          (make config-docs)
//   node src/cli.ts --check    exit 1 when a file is stale or a variable read has no description   (make config-docs-check, CI)
//
// Which variables: the service's real loadConfig (its built dist/config.js) runs against an empty environment that
// records every key read, inside packages/lifecycle's collectConfigErrors (so a missing required value does not stop
// the run: every later read is still recorded). Descriptions: the variable comments of the service's config.ts and
// of the packages it uses (packages/*/src). Build first (make build or the service's pnpm build).
import { existsSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { collectConfigErrors } from '@eventpulse/lifecycle';
import { CONVENTIONS, describe, isSecret, namesIn, parseDescriptions, parseEnvExample, placeholderFor, recordingEnv, renderTable } from './docs.ts';
import type { Described } from './docs.ts';

const REPO = resolve(import.meta.dirname, '../../..');
const check = process.argv.includes('--check');

function packageDescriptions(): Described[] {
  const out: Described[] = [];
  for (const pkg of readdirSync(resolve(REPO, 'packages'))) {
    const dir = resolve(REPO, 'packages', pkg, 'src');
    if (!existsSync(dir)) continue;
    for (const f of readdirSync(dir)) {
      if (!f.endsWith('.ts') || f.endsWith('.spec.ts')) continue;
      out.push(...parseDescriptions(readFileSync(resolve(dir, f), 'utf8'), `packages/${pkg}`));
    }
  }
  return out;
}

async function variablesOf(service: string): Promise<string[]> {
  const dir = resolve(REPO, 'services', service);
  const dist = resolve(dir, 'dist/config.js');
  if (!existsSync(dist)) throw new Error(`${service}: ${dist} missing (build the service first)`);
  // Nest config modules use decorators: reflect-metadata first, from the service's own dependencies.
  const req = createRequire(resolve(dir, 'package.json'));
  try {
    req('reflect-metadata');
  } catch {
    /* not a Nest service */
  }
  const mod = await import(pathToFileURL(dist).href);
  if (typeof mod.loadConfig !== 'function') throw new Error(`${service}: dist/config.js exports no loadConfig`);
  // Run until no error names a new variable: each round fills the variables the errors named with placeholders.
  const all = new Set<string>();
  const values: Record<string, string> = {};
  const realEnv = process.env;
  const quiet = { warn: console.warn, log: console.log };
  console.warn = () => undefined;
  console.log = () => undefined;
  try {
    for (let round = 0; round < 8; round++) {
      const { env, read } = recordingEnv(values);
      process.env = env as NodeJS.ProcessEnv; // helpers that read process.env directly are recorded too
      const r = collectConfigErrors(() => mod.loadConfig(env));
      for (const k of read) all.add(k);
      let added = 0;
      for (const name of (r.errors ?? []).flatMap(namesIn)) {
        if (name in values || !read.has(name)) continue;
        values[name] = placeholderFor(name);
        added++;
      }
      if (added === 0) break;
    }
  } finally {
    process.env = realEnv;
    console.warn = quiet.warn;
    console.log = quiet.log;
  }
  return [...all].sort();
}

async function main() {
  const pkgs = packageDescriptions();
  const services = readdirSync(resolve(REPO, 'services')).filter((s) => existsSync(resolve(REPO, 'services', s, 'src/config.ts'))).sort();
  let failed = false;
  for (const service of services) {
    const own = parseDescriptions(readFileSync(resolve(REPO, 'services', service, 'src/config.ts'), 'utf8'), `services/${service}/src/config.ts`);
    const example = resolve(REPO, 'services', service, '.env.example');
    if (existsSync(example)) own.push(...parseEnvExample(readFileSync(example, 'utf8'), `services/${service}/.env.example`));
    const vars = await variablesOf(service);
    const undocumented: string[] = [];
    const rows = vars.map((name) => {
      const d = describe(name, own) ?? describe(name, pkgs) ?? describe(name, CONVENTIONS);
      if (!d) undocumented.push(name);
      return { name, text: d?.text || '(undocumented)', source: d?.source ?? '', secret: isSecret(name) };
    });
    const file = resolve(REPO, 'services', service, 'CONFIG.md');
    const text = renderTable(service, rows);
    const current = existsSync(file) ? readFileSync(file, 'utf8') : '';
    if (undocumented.length) {
      failed = true;
      console.error(`${service}: ${undocumented.length} variable(s) read without a description comment: ${undocumented.join(', ')}`);
    }
    if (check) {
      if (current !== text) {
        failed = true;
        console.error(`${service}: CONFIG.md is stale (make config-docs)`);
      } else console.log(`${service}: CONFIG.md up to date (${vars.length} variables)`);
    } else {
      writeFileSync(file, text);
      console.log(`${service}: CONFIG.md written (${vars.length} variables${undocumented.length ? `, ${undocumented.length} undocumented` : ''})`);
    }
  }
  process.exit(failed ? 1 : 0);
}

await main();
