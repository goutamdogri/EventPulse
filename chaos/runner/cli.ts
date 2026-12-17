// chaos (Stage 7 step 10, S7-F10): node chaos/runner/cli.ts <command> (make chaos-*)
//
//   list                      the experiments, their status and latest result
//   validate [file...]        schema + semantics of every experiment (or the files given); exit 1 on any error
//   run <id> [--dry-run] [--file <path>]
//                             one experiment (make chaos EXP=<id>); the report is regenerated after it. --file: load
//                             the experiment from that file instead of chaos/experiments/<id>.yaml (same checks; its
//                             id must be <id>). I1's run.sh uses it for a copy aimed at the current Redis / PG primary.
//   self-test [--only a,b] [--nodes] [--keep] [--no-runner]
//                             every injector against chaos-target, then the runner's self-test experiments
//   revert-all                every revert the lock still holds (a crashed run), plus anything labelled
//                             chaos.eventpulse/run (rules, nodes); then the lock is removed
//   note [--human] <text>     a note on the running experiment; --human: a human had to act (recorded as such)
//   report [--check]          regenerate docs/chaos-report.md (--check: fail when it is stale)
//
// Kube context: EP_KUBE_CONTEXT (default k3d-eventpulse), checked against CHAOS_CONTEXTS.
import { existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, resolve } from 'node:path';
import { parse } from 'yaml';
import { kjson, kubectl, ROOT } from '../injectors/kube.ts';
import { RUN_LABEL } from '../injectors/types.ts';
import { undo } from '../injectors/undo.ts';
import { byId, CHAOS, type Experiment, files, load, validate } from './experiment.ts';
import * as lock from './lock.ts';
import { parsePredictions, render, resultLabel, type RunResult } from './report.ts';
import { runExperiment } from './run.ts';
import { contextErrors } from './safety.ts';
import { selfTest } from './selftest.ts';

const CTX = process.env.EP_KUBE_CONTEXT ?? 'k3d-eventpulse';
const REPORT = resolve(ROOT, 'docs/chaos-report.md');
const [cmd, ...args] = process.argv.slice(2);
const flag = (f: string) => args.includes(f);
const opt = (f: string) => {
  const i = args.indexOf(f);
  return i >= 0 ? args[i + 1] : undefined;
};

export function results(): RunResult[] {
  const dir = resolve(CHAOS, 'results');
  const out: RunResult[] = [];
  for (const id of existsSync(dir) ? readdirSync(dir, { withFileTypes: true }).filter((d) => d.isDirectory()) : []) {
    for (const f of readdirSync(resolve(dir, id.name)).filter((x) => x.endsWith('.json'))) out.push(JSON.parse(readFileSync(resolve(dir, id.name, f), 'utf8')));
  }
  return out;
}
function renderNow(): string {
  const exps = files().map((f) => parse(readFileSync(f, 'utf8')) as Experiment);
  const preds = existsSync(resolve(CHAOS, 'predictions.md')) ? parsePredictions(readFileSync(resolve(CHAOS, 'predictions.md'), 'utf8'), exps.map((e) => e.id)) : [];
  return render(exps, results(), preds);
}
function writeReport(): void {
  writeFileSync(REPORT, renderNow());
  console.log(`[chaos] wrote ${REPORT.replace(`${ROOT}/`, '')}`);
}
const needContext = () => {
  const errs = contextErrors(CTX);
  if (errs.length) throw new Error(errs.join('; '));
};

async function main(): Promise<number> {
  switch (cmd) {
    case 'list': {
      const rs = results();
      for (const f of files()) {
        const e = parse(readFileSync(f, 'utf8')) as Experiment;
        const last = rs.filter((r) => r.experiment === e.id).sort((a, b) => a.started_at.localeCompare(b.started_at)).pop();
        console.log(`${e.id.padEnd(34)} ${e.status.padEnd(8)} ${resultLabel(last).padEnd(19)} ${e.inject.map((i) => i.action).join(', ')}`);
      }
      return 0;
    }
    case 'validate': {
      const fs = args.length ? args.map((a) => resolve(a)) : files();
      let bad = 0;
      for (const f of fs) {
        const errs = validate(parse(readFileSync(f, 'utf8')), f);
        if (errs.length) {
          bad++;
          console.log(`FAIL ${basename(f)}\n  ${errs.join('\n  ')}`);
        }
      }
      const catalog = files().filter((f) => /^I([1-9]|1[0-4])-/.test(basename(f))).map((f) => basename(f).split('-')[0]);
      const missing = Array.from({ length: 14 }, (_, i) => `I${i + 1}`).filter((i) => !catalog.includes(i));
      if (!args.length && missing.length) {
        bad++;
        console.log(`FAIL the catalog misses ${missing.join(', ')}`);
      }
      console.log(`[chaos validate] ${fs.length - bad >= 0 ? fs.length : 0} file(s), ${bad ? `${bad} with errors` : 'all valid'}`);
      return bad ? 1 : 0;
    }
    case 'run': {
      const file = opt('--file');
      const id = args.find((a) => !a.startsWith('--') && a !== file);
      if (!id) throw new Error('usage: chaos run <id> [--dry-run] [--file <path>]');
      const e = load(file ? resolve(file) : byId(id));
      if (e.id !== id) throw new Error(`${file} holds experiment ${e.id}, not ${id}`);
      needContext();
      const r = await runExperiment(e, { kubeContext: CTX, dryRun: flag('--dry-run') });
      if (!r) return 0;
      writeReport();
      console.log(`[chaos] ${r.experiment}: ${resultLabel(r)}; MTTD ${r.mttd_s ?? '-'} s (${r.detected_by ?? 'not detected'}), MTTR ${r.mttr_s ?? '-'} s; budget ${JSON.stringify(r.budget)}; audit ${r.audit ? `${r.audit.lost} lost, ${r.audit.duplicates} dup.` : '-'}`);
      for (const x of r.verdict.reasons) console.log(`  - ${x}`);
      console.log(`  record: chaos/results/${r.experiment}/${r.run}.json`);
      return r.reverts_ok ? 0 : 3;
    }
    case 'self-test': {
      needContext();
      const r = await selfTest(CTX, { only: opt('--only')?.split(','), nodes: flag('--nodes') || process.env.NODES === '1', keep: flag('--keep') || process.env.KEEP === '1', runner: !flag('--no-runner') });
      const bad = [...r.injectors.filter((x) => !x.ok), ...r.runner.filter((x) => !x.ok)];
      console.log(`[chaos self-test] injectors ${r.injectors.filter((x) => x.ok && !x.skipped).length} ok, ${r.injectors.filter((x) => x.skipped).length} skipped, ${r.injectors.filter((x) => !x.ok).length} failed; runner ${r.runner.filter((x) => x.ok).length}/${r.runner.length}`);
      for (const x of r.injectors) console.log(`  ${x.skipped ? 'skip' : x.ok ? 'ok  ' : 'FAIL'} ${x.injector.padEnd(16)} ${x.skipped ?? x.detail}`);
      for (const x of r.runner) console.log(`  ${x.ok ? 'ok  ' : 'FAIL'} ${x.experiment.padEnd(16)} ${x.detail}`);
      if (r.runner.length) writeReport();
      return bad.length ? 1 : 0;
    }
    case 'revert-all': {
      needContext();
      const s = await lock.read(CTX);
      let ok = true;
      if (s) {
        console.log(`[chaos revert-all] run ${s.run} (${s.experiment}): ${s.undos.length} revert(s)`);
        for (const u of [...s.undos].reverse()) {
          try {
            console.log(`  ${await undo(CTX, u)}`);
          } catch (e) {
            ok = false;
            console.log(`  FAILED ${u.kind}: ${(e as Error).message.slice(0, 300)}`);
          }
        }
      } else console.log('[chaos revert-all] no lock: sweeping labels only');
      // leftovers by label: rules and other objects, cordoned nodes
      await kubectl(CTX, 'delete', 'prometheusrules.monitoring.coreos.com,networkpolicies,configmaps', '-A', '-l', RUN_LABEL, '--ignore-not-found').catch((e) => console.log(`  label sweep: ${(e as Error).message.slice(0, 200)}`));
      for (const n of (await kjson(CTX, 'get', 'nodes')).items.filter((x: any) => x.metadata.annotations?.[RUN_LABEL])) {
        await kubectl(CTX, 'uncordon', n.metadata.name);
        await kubectl(CTX, 'annotate', 'node', n.metadata.name, `${RUN_LABEL}-`);
        console.log(`  uncordoned ${n.metadata.name}`);
      }
      if (ok) await lock.release(CTX);
      console.log(ok ? '[chaos revert-all] done; lock removed' : '[chaos revert-all] some reverts failed: the lock stays; fix and run again');
      return ok ? 0 : 1;
    }
    case 'note': {
      needContext();
      const text = args.filter((a) => a !== '--human').join(' ');
      if (!text) throw new Error('usage: chaos note [--human] <text>');
      const s = await lock.note(CTX, text, flag('--human'));
      console.log(`[chaos note] added to ${s.run}${flag('--human') ? ' (human action)' : ''}`);
      return 0;
    }
    case 'report':
      // --check (CI): the committed report matches the experiments, results and predictions
      if (flag('--check')) {
        const ok = existsSync(REPORT) && readFileSync(REPORT, 'utf8') === renderNow();
        console.log(ok ? '[chaos report] docs/chaos-report.md is current' : '[chaos report] docs/chaos-report.md is stale: make chaos-report');
        return ok ? 0 : 1;
      }
      writeReport();
      return 0;
    default:
      console.log('usage: chaos list | validate [file...] | run <id> [--dry-run] [--file <path>] | self-test [--only a,b] [--nodes] [--keep] | revert-all | note [--human] <text> | report');
      return cmd ? 2 : 0;
  }
}

main().then(
  (code) => process.exit(code),
  (e) => {
    console.error(`[chaos] ERROR: ${(e as Error).message}`);
    process.exit(2);
  },
);
