// make rollout-audit (Stage 7 step 9, S7-F5): a rollout under constant load through Envoy, judged by the audit.
//
//   1. a run-scoped tenant + key through the edge; restart counts; Prometheus and the edge reachable
//   2. k6 at RATE/s for STEADY_S (phase "before"); the consumer groups' lag at steady state = the baseline
//   3. k6 continues (phase "during") while the rollout runs, until no pod of the component is still terminating
//   4. k6 for AFTER_S more (phase "after")
//   5. drain: every acknowledged event of the tenant in ClickHouse (or the sink caught up and some are missing);
//      lag back to baseline; pages fired in the window; container restarts; rebalances
//   6. verdict (src/verdict.ts) -> docs/generated/rolling-deploy.json + docs/reports/stage-7-rolling-deploy.md
//
// Actions:
//   restart     kubectl rollout restart (StrimziPodSet: the manual-rolling-update annotation, brokers one at a time)
//   upgrade     helmfile apply of the component's releases at VERSION (a real image bump; `all` includes ep-jobs,
//               so the migration hooks run first under the same load)
//   delete-pod  SIGTERM to one pod of each workload, one after the other (graceful shutdown in the cluster)
//   negative    the negative control: with no load, preStop 0 and SHUTDOWN_DEADLINE_MS=1 on the component; under
//               load, a restart; then the release is rolled back. It is EXPECTED to fail (failed requests).
//
// Env: COMPONENT (ingest-api | apis | consumers | all | data | <workload>), ACTION, RATE (200), RUNS (1), VERSION,
// ENV (local), EP_KUBE_CONTEXT, EDGE_URL (local default http://localhost:18080; unreachable -> port-forward),
// PROM_URL (http://localhost:19090; -> port-forward), STEADY_S (60), AFTER_S (60), ROLLOUT_TIMEOUT_S (600),
// DRAIN_TIMEOUT_S (300), LAG_TIMEOUT_S (180), MAX_DUPLICATE_RATIO (0.02), LAG_SLACK (200), DRY_RUN=1 (plan only).
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { ch, CTX, k6Phase, kjson, kubectl, loadTenant, log, Prom, reach, restarts, restartsBetween, ROOT, run, sleep } from './cluster.ts';
import { ALL_GROUPS, component, selectorOf, type Workload } from './components.ts';
import { type Action, addRun, CAVEAT_LOCAL, markdown, type RollingDeployFile, type RunRecord, spliceReport } from './report.ts';
import { DEFAULT_THRESHOLDS, judge, type Measurements, type Thresholds } from './verdict.ts';

const num = (k: string, d: number) => (process.env[k] ? Number(process.env[k]) : d);
const COMPONENT = process.env.COMPONENT || 'ingest-api';
const ACTION = (process.env.ACTION || 'restart') as Action;
const RATE = num('RATE', 200);
const RUNS = num('RUNS', 1);
const ENV = process.env.ENV || 'local';
const VERSION = process.env.VERSION || null;
const STEADY_S = num('STEADY_S', 60);
const AFTER_S = num('AFTER_S', 60);
const ROLLOUT_TIMEOUT_S = num('ROLLOUT_TIMEOUT_S', 600);
const DRAIN_TIMEOUT_S = num('DRAIN_TIMEOUT_S', 300);
const LAG_TIMEOUT_S = num('LAG_TIMEOUT_S', 180);
const T: Thresholds = { ...DEFAULT_THRESHOLDS, maxDuplicateRatio: num('MAX_DUPLICATE_RATIO', DEFAULT_THRESHOLDS.maxDuplicateRatio), lagSlack: num('LAG_SLACK', DEFAULT_THRESHOLDS.lagSlack) };
const GEN = resolve(ROOT, 'docs/generated/rolling-deploy.json');
const REPORT = resolve(ROOT, 'docs/reports/stage-7-rolling-deploy.md');

if (!['restart', 'upgrade', 'delete-pod', 'negative'].includes(ACTION)) throw new Error(`ACTION=${ACTION}: restart | upgrade | delete-pod | negative`);
if (ACTION === 'upgrade' && !VERSION) throw new Error('ACTION=upgrade needs VERSION=sha-<12 hex> (images in the registry the environment pulls from)');
const workloads = component(COMPONENT);
if (ACTION === 'negative' && workloads.some((w) => w.kind !== 'deployment' || w.ns !== 'ep-app' || w.release !== w.name)) {
  throw new Error('ACTION=negative changes values of single-Deployment app releases only: COMPONENT=ingest-api (or query-api, admin-api, apis)');
}

const HF = ['-f', 'deploy/helmfile.yaml.gotmpl', '-e', ENV, '--kube-context', CTX];

/** trigger the rollout of every workload; resolves when all of them are complete (or throws on timeout) */
async function rollout(ws: Workload[], action: Action): Promise<void> {
  const deadline = Date.now() + ROLLOUT_TIMEOUT_S * 1000;
  const deps = ws.filter((w) => w.kind === 'deployment');
  const sets = ws.filter((w) => w.kind === 'strimzipodset');
  const t0 = new Date();
  if (action === 'upgrade') {
    const releases = [...new Set(deps.map((w) => w.release!))];
    // `all`: the migration Jobs (ep-jobs, pre-upgrade hooks) run first, under the same load (step 9.2)
    if (COMPONENT === 'all') releases.unshift('ep-jobs');
    const sel = releases.flatMap((r) => ['-l', `name=${r}`]);
    log(`helmfile apply ${releases.join(', ')} at ${VERSION}`);
    await run('helmfile', [...HF, ...sel, 'apply', '--suppress-diff', '--skip-diff-on-install'], { EP_IMAGE_TAG: VERSION!, EP_HELM_TIMEOUT: String(ROLLOUT_TIMEOUT_S) });
  } else if (action === 'delete-pod') {
    for (const w of ws) {
      const pods = (await kjson('-n', w.ns, 'get', 'pods', '-l', selectorOf(w))).items.filter((p: any) => p.status.phase === 'Running' && !p.metadata.deletionTimestamp);
      if (pods.length === 0) throw new Error(`no running pod of ${w.name}`);
      const oldest = pods.sort((a: any, b: any) => a.metadata.creationTimestamp.localeCompare(b.metadata.creationTimestamp))[0];
      log(`SIGTERM ${w.ns}/${oldest.metadata.name} (delete pod)`);
      await kubectl('-n', w.ns, 'delete', 'pod', oldest.metadata.name, '--wait=true', `--timeout=${ROLLOUT_TIMEOUT_S}s`);
      await waitReady(w, deadline);
    }
    return;
  } else {
    for (const w of deps) await kubectl('-n', w.ns, 'rollout', 'restart', `deploy/${w.name}`);
    for (const s of sets) await kubectl('-n', s.ns, 'annotate', '--overwrite', `strimzipodset/${s.name}`, 'strimzi.io/manual-rolling-update=true');
  }
  await Promise.all([
    ...deps.map((w) => kubectl('-n', w.ns, 'rollout', 'status', `deploy/${w.name}`, `--timeout=${Math.max(1, Math.round((deadline - Date.now()) / 1000))}s`)),
    ...sets.map((s) => waitStrimziRolled(s, t0, deadline)),
  ]);
}

async function waitReady(w: Workload, deadline: number): Promise<void> {
  while (Date.now() < deadline) {
    const d = await kjson('-n', w.ns, 'get', 'deploy', w.name);
    if ((d.status.readyReplicas ?? 0) >= (d.spec.replicas ?? 0) && (d.status.updatedReplicas ?? 0) >= (d.spec.replicas ?? 0)) return;
    await sleep(2000);
  }
  throw new Error(`${w.name} not ready again within the timeout`);
}

/** every broker pod recreated after t0 and ready, the annotation consumed by the operator */
async function waitStrimziRolled(s: Workload, t0: Date, deadline: number): Promise<void> {
  while (Date.now() < deadline) {
    const pods = (await kjson('-n', s.ns, 'get', 'pods', '-l', selectorOf(s))).items;
    const fresh = pods.filter((p: any) => new Date(p.metadata.creationTimestamp) > t0 && (p.status.conditions ?? []).some((c: any) => c.type === 'Ready' && c.status === 'True'));
    const set = await kjson('-n', s.ns, 'get', 'strimzipodset', s.name);
    if (pods.length > 0 && fresh.length === pods.length && !set.metadata.annotations?.['strimzi.io/manual-rolling-update']) return;
    await sleep(5000);
  }
  throw new Error(`Strimzi did not finish rolling ${s.name} within the timeout`);
}

/** pods of the workloads still terminating (deletionTimestamp set): the rollout's tail */
async function terminating(ws: Workload[]): Promise<number> {
  let n = 0;
  for (const w of ws) n += (await kjson('-n', w.ns, 'get', 'pods', '-l', selectorOf(w))).items.filter((p: any) => p.metadata.deletionTimestamp).length;
  return n;
}

const lagQ = (g: string) => `sum(kafka_consumergroup_lag{consumergroup="${g}"})`;

async function once(i: number): Promise<RunRecord> {
  const id = `${new Date().toISOString().slice(0, 19).replace(/[-:T]/g, '')}-${COMPONENT}-${ACTION}`.slice(0, 60);
  const dir = resolve(ROOT, '.run/rollout-audit', id);
  const stops: (() => void)[] = [];
  const t0 = Date.now();
  try {
    const edge = await reach(process.env.EDGE_URL ?? 'http://localhost:18080', 'envoy', 'ep-app', 18580, 8080, '/ready', stops);
    const prom = new Prom(await reach(process.env.PROM_URL ?? 'http://localhost:19090', 'kps-prometheus', 'ep-observability', 19590, 9090, '/-/ready', stops));
    log(`run ${i + 1}/${RUNS}: ${COMPONENT} (${workloads.map((w) => w.name).join(', ')}) ${ACTION} at ${RATE}/s, edge ${edge}, context ${CTX}`);

    if (ACTION === 'negative') {
      for (const w of workloads) {
        log(`negative control: ${w.release}: preStop 0, SHUTDOWN_DEADLINE_MS=1 (no load yet)`);
        await run('helm', ['--kube-context', CTX, '-n', w.ns, 'upgrade', w.release!, `deploy/helm/${w.release}`, '--reuse-values', '--set', 'preStop.sleepSeconds=0', '--set-string', 'env.SHUTDOWN_DEADLINE_MS=1', '--wait', `--timeout=${ROLLOUT_TIMEOUT_S}s`]);
      }
    }

    const { tenant, key } = await loadTenant(edge, 'rollout', RATE);
    const r0 = await restarts(['ep-app', 'ep-data']);

    log(`phase before: ${STEADY_S} s at ${RATE}/s`);
    const before = await k6Phase(dir, 'before', edge, key, RATE, STEADY_S).done;
    const baseline: Record<string, number | null> = {};
    for (const g of ALL_GROUPS) baseline[g] = await prom.one(lagQ(g));

    log('phase during: the rollout under load');
    const during = k6Phase(dir, 'during', edge, key, RATE, ROLLOUT_TIMEOUT_S + 300);
    await sleep(3000);
    const tr = Date.now();
    let completed = true;
    let detail: string | undefined;
    try {
      await rollout(workloads, ACTION === 'negative' ? 'restart' : ACTION);
      const until = Date.now() + 120_000;
      while (Date.now() < until && (await terminating(workloads)) > 0) await sleep(2000);
    } catch (e) {
      completed = false;
      detail = (e as Error).message.slice(0, 300);
      log(`rollout failed: ${detail}`);
    }
    const rolloutS = (Date.now() - tr) / 1000;
    during.stop();
    const duringS = await during.done;

    log(`phase after: ${AFTER_S} s`);
    const after = await k6Phase(dir, 'after', edge, key, RATE, AFTER_S).done;
    const windowS = Math.ceil((Date.now() - t0) / 1000);

    // drain: every 202 stored, or the raw sink caught up (then what is missing is missing)
    const accepted = [before, duringS, after].reduce((a, p) => a + (p.by_status['202'] ?? 0), 0);
    const q = `FROM events_raw WHERE tenant_id = '${tenant}' AND type = 'autoscaling.load'`;
    let distinct = 0;
    let drained = false;
    const until = Date.now() + DRAIN_TIMEOUT_S * 1000;
    while (Date.now() < until) {
      distinct = Number(await ch(`SELECT uniqExact(event_id) ${q}`));
      if (distinct >= accepted) {
        drained = true;
        break;
      }
      const lag = await prom.one(lagQ('sink-clickhouse'));
      if (lag !== null && lag <= (baseline['sink-clickhouse'] ?? 0) + T.lagSlack && Date.now() > until - DRAIN_TIMEOUT_S * 500) {
        drained = true;
        break;
      }
      await sleep(5000);
    }
    const rows = Number(await ch(`SELECT count() ${q}`));

    // lag back to baseline
    const lag: Measurements['lag'] = {};
    const lagUntil = Date.now() + LAG_TIMEOUT_S * 1000;
    while (true) {
      for (const g of ALL_GROUPS) lag[g] = { baseline: baseline[g], end: await prom.one(lagQ(g)) };
      const back = Object.values(lag).every((l) => l.end === null || l.end <= (l.baseline ?? 0) + T.lagSlack);
      if (back || Date.now() > lagUntil) break;
      await sleep(10_000);
    }

    const pages = (await prom.query(`max_over_time(ALERTS{alertstate="firing",severity="page"}[${windowS}s])`).catch(() => [])).map((r) => r.metric.alertname);
    const rebalances = await prom.one(`sum(increase(ep_consumer_rebalances_total[${windowS}s]))`);
    const r1 = await restarts(['ep-app', 'ep-data']);

    const m: Measurements = {
      phases: { before, during: duringS, after },
      stored: { distinct, rows, drained },
      lag,
      pages_fired: [...new Set(pages)],
      rollout: { completed, seconds: rolloutS, detail },
      restarts: restartsBetween(r0, r1),
      rebalances: rebalances === null ? null : Math.round(rebalances),
    };
    const verdict = judge(m, T);
    const p99 = (p: { latency_ms: Record<string, number> | null }) => p.latency_ms?.['p(99)'] ?? null;
    writeFileSync(resolve(dir, 'measurements.json'), `${JSON.stringify({ tenant, measurements: m, verdict }, null, 2)}\n`);
    return {
      id,
      at: new Date().toISOString(),
      env: ENV,
      component: COMPONENT,
      action: ACTION,
      workloads: workloads.map((w) => w.name),
      version: VERSION,
      rate: RATE,
      rollout_s: rolloutS,
      p99_ms: { before: p99(before), during: p99(duringS), after: p99(after) },
      rebalances: m.rebalances,
      verdict,
      expected: ACTION === 'negative' ? !verdict.clean : verdict.clean,
      caveat: ENV === 'local' || ENV === 'ci' ? CAVEAT_LOCAL : `${ENV}: real nodes`,
    };
  } finally {
    if (ACTION === 'negative') {
      for (const w of workloads) {
        log(`negative control: rolling ${w.release} back to the settings before it`);
        await run('helm', ['--kube-context', CTX, '-n', w.ns, 'rollback', w.release!, '0', '--wait', `--timeout=${ROLLOUT_TIMEOUT_S}s`]).catch((e) => log(`ROLLBACK FAILED, fix by hand (helm rollback ${w.release}): ${e.message}`));
      }
    }
    for (const s of stops) s();
  }
}

function record(r: RunRecord): void {
  const cur: RollingDeployFile | null = existsSync(GEN) ? JSON.parse(readFileSync(GEN, 'utf8')) : null;
  const next = addRun(cur, r);
  writeFileSync(GEN, `${JSON.stringify(next, null, 2)}\n`);
  const doc = existsSync(REPORT) ? readFileSync(REPORT, 'utf8') : '# Stage 7 rolling deployment under load\n';
  writeFileSync(REPORT, spliceReport(doc, markdown(next)));
}

async function main(): Promise<void> {
  if (process.env.DRY_RUN === '1') {
    console.log(JSON.stringify({ component: COMPONENT, action: ACTION, workloads, rate: RATE, runs: RUNS, env: ENV, context: CTX, version: VERSION, thresholds: T }, null, 2));
    return;
  }
  let ok = true;
  for (let i = 0; i < RUNS; i++) {
    const r = await once(i);
    record(r);
    const t = r.verdict.totals;
    const head = ACTION === 'negative' ? (r.expected ? 'NEGATIVE CONTROL FAILED, AS EXPECTED' : 'NEGATIVE CONTROL PASSED: THE TEST CANNOT FAIL') : r.verdict.clean ? 'CLEAN' : 'NOT CLEAN';
    console.log(`[rollout-audit] ${head}: ${COMPONENT} ${ACTION}, ${t.requests} requests, ${t.failed} failed, ${t.lost} lost, ${t.duplicates} duplicates (bound ${t.duplicate_bound}), rollout ${Math.round(r.rollout_s)} s`);
    for (const f of r.verdict.failures) console.log(`  FAIL ${f}`);
    for (const w of r.verdict.warnings) console.log(`  warn ${w}`);
    ok &&= r.expected;
  }
  process.exit(ok ? 0 : 1);
}

main().catch((e) => {
  log(`ERROR: ${(e as Error).stack ?? e}`);
  process.exit(2);
});
