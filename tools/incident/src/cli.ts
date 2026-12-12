// tools/incident (Stage 7 step 11, S7-F11): node tools/incident/src/cli.ts <command>   (make incident-*)
//
//   timeline --from <t> --to <t> [--sources alert,k8s,helm,deploy,rollout,chaos,annotation,note] [--all-events]
//            [--json] [--save <file>]
//       the incident's timeline from real sources, merged and sorted, as a Markdown table (phases suggested)
//   budget --slo <name> --from <t> --to <t> [--json]
//       error budget consumed in the window and minutes of equivalent full unavailability
//   actions <postmortem.md> [--create | --checklist]
//       the action items without a tracking link: prints the GitHub issues it would open (default), opens them and
//       writes the URLs back (--create; needs gh, authenticated), or writes a checklist into the file (--checklist)
//   check [files...]
//       every postmortem (docs/postmortems/*.md but TEMPLATE.md and working-notes.md): sections, owners, due dates,
//       verification of every item whose due date passed (make postmortem-check)
//
// Times: ISO 8601, "now", or -90m / -2h / -1d. Context: EP_KUBE_CONTEXT (default k3d-eventpulse); Prometheus:
// PROM_URL (default http://localhost:19090); Grafana: GRAFANA_URL + GRAFANA_AUTH (optional).
import { execFile } from 'node:child_process';
import { existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, relative, resolve } from 'node:path';
import { promisify } from 'node:util';
import { budgetMarkdown, compute, loadSlo, windowQueries } from './budget.ts';
import { actionItems, check, empty, issueArgs, setTracking, withChecklist } from './postmortem.ts';
import { fetchAlerts, fetchAnnotations, fetchHelm, fetchK8s, localEntries, ROOT } from './sources.ts';
import { dur, fmt, parseTime } from './time.ts';
import { type Entry, markdown, merge, suggestPhases } from './timeline.ts';

const pexec = promisify(execFile);
const CTX = process.env.EP_KUBE_CONTEXT ?? 'k3d-eventpulse';
const PROM = process.env.PROM_URL ?? 'http://localhost:19090';
const NOTES = 'docs/postmortems/working-notes.md';
const [cmd, ...args] = process.argv.slice(2);
const opt = (f: string) => {
  const i = args.indexOf(f);
  return i >= 0 ? args[i + 1] : undefined;
};
const flag = (f: string) => args.includes(f);
const log = (m: string) => process.stderr.write(`[incident] ${m}\n`);

function window(): { from: number; to: number } {
  const from = parseTime(opt('--from') ?? '-2h');
  const to = parseTime(opt('--to') ?? 'now');
  if (to <= from) throw new Error('--to must be after --from');
  return { from, to };
}

async function promScalar(q: string, at: number): Promise<number> {
  const r = await fetch(`${PROM}/api/v1/query?query=${encodeURIComponent(q)}&time=${at / 1000}`, { signal: AbortSignal.timeout(30_000) });
  const j = (await r.json()) as any;
  if (j.status !== 'success') throw new Error(`prometheus: ${j.error}`);
  return Number(j.data.result[0]?.value[1] ?? 0);
}

async function timeline(): Promise<number> {
  const { from, to } = window();
  const want = new Set((opt('--sources') ?? 'alert,k8s,helm,deploy,rollout,chaos,annotation,note').split(','));
  const lists: Entry[][] = [];
  const got = async (name: string, f: () => Promise<Entry[]>) => {
    if (!want.has(name)) return;
    try {
      const e = await f();
      lists.push(e);
      log(`${name}: ${e.length} entries`);
    } catch (err) {
      log(`${name}: unavailable (${(err as Error).message.slice(0, 120)})`);
    }
  };
  await got('alert', () => fetchAlerts(PROM, from, to));
  await got('k8s', () => fetchK8s(CTX, flag('--all-events')));
  await got('helm', () => fetchHelm(CTX));
  if (process.env.GRAFANA_URL) await got('annotation', () => fetchAnnotations(process.env.GRAFANA_URL!, process.env.GRAFANA_AUTH, from, to));
  const local = localEntries(NOTES);
  lists.push(local.entries.filter((e) => want.has(e.source)));
  log(`local records: ${local.found.join(', ') || 'none'}`);
  const entries = suggestPhases(merge(lists, from, to));
  const out = flag('--json') ? `${JSON.stringify(entries, null, 1)}\n` : markdown(entries, from, to);
  const save = opt('--save');
  if (save) {
    writeFileSync(resolve(process.cwd(), save), out);
    log(`saved ${save}`);
  } else process.stdout.write(out);
  return 0;
}

async function budget(): Promise<number> {
  const name = opt('--slo') ?? 'ingest-availability';
  const { from, to } = window();
  const s = loadSlo(name);
  const secs = (to - from) / 1000;
  const q = windowQueries(s, secs);
  const b = compute(s, await promScalar(q.good, to), await promScalar(q.total, to), secs);
  if (flag('--json')) console.log(JSON.stringify(b, null, 2));
  else console.log(`${fmt(from)} to ${fmt(to)} UTC (${dur(to - from)})\n\n${budgetMarkdown(b)}`);
  return 0;
}

async function actions(): Promise<number> {
  const file = args.find((a) => !a.startsWith('--'));
  if (!file) throw new Error('usage: incident actions <postmortem.md> [--create | --checklist]');
  const path = resolve(process.cwd(), file);
  let md = readFileSync(path, 'utf8');
  if (flag('--checklist')) {
    writeFileSync(path, withChecklist(md));
    console.log(`[incident actions] checklist written into ${relative(ROOT, path)}`);
    return 0;
  }
  const slug = basename(path, '.md');
  const link = `docs/postmortems/${basename(path)}`;
  const todo = actionItems(md).filter((a) => !empty(a.action) && empty(a.tracking));
  if (todo.length === 0) {
    console.log('[incident actions] every action item already has a tracking link');
    return 0;
  }
  for (const a of todo) {
    const ghArgs = issueArgs(slug, a, link);
    if (!flag('--create')) {
      console.log(`would run: gh ${ghArgs.map((x) => (/\s/.test(x) ? JSON.stringify(x) : x)).join(' ')}`);
      continue;
    }
    for (const [label, color] of [['postmortem', 'B60205'], ['action-item', 'FBCA04']]) await pexec('gh', ['label', 'create', label, '--color', color, '--force'], { cwd: ROOT }).catch(() => {});
    const { stdout } = await pexec('gh', ghArgs, { cwd: ROOT });
    const url = stdout.trim().split('\n').pop()!;
    md = setTracking(md, a, url);
    writeFileSync(path, md);
    console.log(`[incident actions] ${a.action.slice(0, 60)}: ${url}`);
  }
  if (!flag('--create')) console.log('(dry run: add --create to open them, or --checklist to track them in the file)');
  return 0;
}

function checkAll(): number {
  const dir = resolve(ROOT, 'docs/postmortems');
  const files = args.length ? args.map((a) => resolve(process.cwd(), a)) : existsSync(dir) ? readdirSync(dir).filter((f) => f.endsWith('.md') && !['TEMPLATE.md', 'working-notes.md', 'README.md'].includes(f)).map((f) => resolve(dir, f)) : [];
  const today = new Date().toISOString().slice(0, 10);
  let bad = 0;
  for (const f of files) {
    const errs = check(readFileSync(f, 'utf8'), today);
    if (errs.length) {
      bad++;
      console.log(`FAIL ${relative(ROOT, f)}\n  ${errs.join('\n  ')}`);
    } else console.log(`ok   ${relative(ROOT, f)}`);
  }
  console.log(`[postmortem-check] ${files.length} postmortem(s)${bad ? `, ${bad} failing` : ', all pass'}`);
  return bad ? 1 : 0;
}

const run: Record<string, () => Promise<number> | number> = { timeline, budget, actions, check: checkAll };
(async () => {
  if (!cmd || !run[cmd]) {
    console.log('usage: incident timeline | budget | actions | check (see the header of tools/incident/src/cli.ts)');
    return cmd ? 2 : 0;
  }
  return run[cmd]();
})().then(
  (code) => process.exit(code),
  (e) => {
    console.error(`[incident] ERROR: ${(e as Error).message}`);
    process.exit(2);
  },
);
