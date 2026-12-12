// `make chaos-self-test` (Stage 7 step 10.5): every injector against the throw-away chaos-target (ep-chaos-test):
// apply, observe the effect, revert, observe it gone; then the runner's own self-test experiments (an abort that
// reverts, a fault that recovers with MTTD and MTTR). Node injectors only with NODES=1 (they disturb the whole
// cluster). Results: docs/generated/chaos-self-test.json.
import { type ChildProcess, spawn } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parse } from 'yaml';
import { INJECTORS } from '../injectors/registry.ts';
import { helm, kjson, kubectl, kubectlIn, livePods, ROOT, sleep } from '../injectors/kube.ts';
import type { Ctx, Params, Undo } from '../injectors/types.ts';
import { undo } from '../injectors/undo.ts';
import { byId, load } from './experiment.ts';
import { runExperiment } from './run.ts';
import { envOf } from './safety.ts';

const NS = 'ep-chaos-test';
const SEL = 'app.kubernetes.io/name=chaos-target';
const T = { ns: NS, selector: SEL, container: 'chaos-target' };

async function until(what: string, f: () => Promise<boolean>, timeoutS = 90): Promise<void> {
  const end = Date.now() + timeoutS * 1000;
  while (Date.now() < end) {
    if (await f().catch(() => false)) return;
    await sleep(2000);
  }
  throw new Error(`timed out (${timeoutS} s) waiting for: ${what}`);
}

/** a port-forward to one pod; returns the local base URL */
async function forward(ctx: string, pod: string, port: number, stops: (() => void)[]): Promise<string> {
  const p: ChildProcess = spawn('kubectl', ['--context', ctx, '-n', NS, 'port-forward', `pod/${pod}`, `${port}:8080`], { stdio: 'ignore' });
  stops.push(() => p.kill());
  const url = `http://127.0.0.1:${port}`;
  await until(`port-forward to ${pod}`, async () => (await fetch(`${url}/ping`, { signal: AbortSignal.timeout(1000) })).ok, 30);
  return url;
}
const getJson = async (url: string) => (await fetch(url, { signal: AbortSignal.timeout(8000) })).json() as Promise<any>;

interface Case {
  /** the injector's parameters (the injectors pick the oldest target pod: b) */
  params: () => Params;
  before?: (h: Harness) => Promise<void>;
  effect: (h: Harness) => Promise<boolean>;
  gone: (h: Harness) => Promise<boolean>;
  after?: (h: Harness) => Promise<void>;
  nodes?: boolean;
}
interface Harness {
  ctx: string;
  a: string;
  b: string;
  bIp: string;
  /** /probe from pod a to pod b */
  probe: () => Promise<{ ok: boolean; ms: number }>;
  du: () => Promise<number>;
  baseline: number;
  undos: Undo[];
  prom: string | null;
}
const readyCount = async (h: Harness) => (await livePods(h.ctx, NS, SEL)).filter((p) => p.ready).length;
const debugAlive = async (h: Harness) => {
  const pod = await kjson(h.ctx, '-n', NS, 'get', 'pod', h.b);
  return (pod.status.ephemeralContainerStatuses ?? []).some((c: any) => c.state?.running);
};

export const CASES: Record<string, Case> = {
  'pod-kill': {
    params: () => ({ target: T, count: 1, force: true }),
    effect: async (h) => !(await livePods(h.ctx, NS, SEL)).some((p) => p.name === h.b),
    gone: async (h) => (await readyCount(h)) === 2,
  },
  'net-delay': {
    params: () => ({ target: T, delay: '400ms' }),
    effect: async (h) => (await h.probe()).ms >= h.baseline + 300,
    gone: async (h) => (await h.probe()).ms < h.baseline + 150,
  },
  'net-loss': {
    params: () => ({ target: T, loss: '100%' }),
    effect: async (h) => !(await h.probe()).ok,
    gone: async (h) => (await h.probe()).ok,
  },
  'net-partition': {
    // b drops everything to and from every chaos-target pod (a included)
    params: () => ({ target: T, to: { ns: NS, selector: SEL }, mode: 'drop' }),
    effect: async (h) => !(await h.probe()).ok,
    gone: async (h) => (await h.probe()).ok,
  },
  'disk-fill': {
    params: () => ({ target: T, path: '/data', size: '64Mi', max_size: '128Mi' }),
    effect: async (h) => (await h.du()) >= 64 * 2 ** 20,
    gone: async (h) => (await h.du()) === 0,
  },
  'cpu-stress': {
    params: () => ({ target: T, workers: 1 }),
    effect: debugAlive,
    gone: async (h) => !(await debugAlive(h)),
  },
  'io-throttle': {
    params: () => ({ target: T, path: '/data', workers: 1 }),
    effect: debugAlive,
    gone: async (h) => !(await debugAlive(h)),
  },
  'values-override': {
    params: () => ({ release: 'chaos-target', ns: NS, chart: 'chaos/target/chart', set_string: { 'env.CHAOS_MARK': 'on' } }),
    effect: async (h) => (await Promise.all((await livePods(h.ctx, NS, SEL)).map((p) => kjson(h.ctx, '-n', NS, 'get', 'pod', p.name)))).every((p) => p.spec.containers[0].env?.some((e: any) => e.name === 'CHAOS_MARK')),
    gone: async (h) => (await Promise.all((await livePods(h.ctx, NS, SEL)).map((p) => kjson(h.ctx, '-n', NS, 'get', 'pod', p.name)))).every((p) => !p.spec.containers[0].env?.some((e: any) => e.name === 'CHAOS_MARK')) && (await readyCount(h)) === 2,
  },
  scale: {
    params: () => ({ ns: NS, resource: 'deployment/chaos-target', replicas: 1 }),
    effect: async (h) => (await livePods(h.ctx, NS, SEL)).length === 1,
    gone: async (h) => (await readyCount(h)) === 2,
  },
  'pause-consumer': {
    params: () => ({ ns: NS, resource: 'deployment/chaos-target' }),
    before: async (h) => {
      await helm(h.ctx, '-n', NS, 'upgrade', 'chaos-target', 'chaos/target/chart', '--reuse-values', '--set', 'keda.enabled=true', '--wait');
    },
    effect: async (h) => (await livePods(h.ctx, NS, SEL)).length === 0,
    gone: async (h) => (await readyCount(h)) === 2,
    after: async (h) => {
      await helm(h.ctx, '-n', NS, 'upgrade', 'chaos-target', 'chaos/target/chart', '--reuse-values', '--set', 'keda.enabled=false', '--wait');
    },
  },
  'stop-component': {
    params: () => ({ ns: NS, component: 'deployment/chaos-target' }),
    effect: async (h) => (await livePods(h.ctx, NS, SEL)).length === 0,
    gone: async (h) => (await readyCount(h)) === 2,
  },
  'alert-style': {
    params: () => ({ style: 'cause' }),
    effect: async (h) => !!(await kjson(h.ctx, '-n', 'ep-observability', 'get', 'prometheusrule', 'chaos-cause-alerts')) && (!h.prom || (await getJson(`${h.prom}/api/v1/rules`)).data.groups.some((g: any) => g.name === 'chaos-cause-alerts')),
    gone: async (h) => !(await kjson(h.ctx, '-n', 'ep-observability', 'get', 'prometheusrule', 'chaos-cause-alerts').catch(() => null)),
  },
  'alert-misroute': {
    // a copy of the live Alertmanager config in ep-chaos-test: the real one is never touched by the self-test
    params: () => ({ ns: NS, secret: 'chaos-selftest-alertmanager' }),
    before: async (h) => {
      const s = await kjson(h.ctx, '-n', 'ep-observability', 'get', 'secret', 'alertmanager-kps-alertmanager');
      await kubectlIn(h.ctx, JSON.stringify({ apiVersion: 'v1', kind: 'Secret', metadata: { name: 'chaos-selftest-alertmanager', namespace: NS }, data: s.data }), 'apply', '-f', '-');
    },
    effect: async (h) => !JSON.stringify(await amConfig(h)).includes('"receiver":"pager"'),
    gone: async (h) => JSON.stringify(await amConfig(h)).includes('"receiver":"pager"'),
  },
  'node-drain': {
    nodes: true,
    params: () => ({ of: { ns: NS, selector: SEL } }),
    effect: async (h) => (await kjson(h.ctx, 'get', 'nodes')).items.some((n: any) => n.spec.unschedulable),
    gone: async (h) => !(await kjson(h.ctx, 'get', 'nodes')).items.some((n: any) => n.spec.unschedulable),
  },
  'node-stop': {
    nodes: true,
    params: () => ({ of: { ns: NS, selector: SEL } }),
    effect: async (h) => (await kjson(h.ctx, 'get', 'nodes')).items.some((n: any) => n.status.conditions.some((c: any) => c.type === 'Ready' && c.status !== 'True')),
    gone: async (h) => (await kjson(h.ctx, 'get', 'nodes')).items.every((n: any) => n.status.conditions.some((c: any) => c.type === 'Ready' && c.status === 'True')),
  },
};
async function amConfig(h: Harness): Promise<any> {
  const s = await kjson(h.ctx, '-n', NS, 'get', 'secret', 'chaos-selftest-alertmanager');
  const key = Object.keys(s.data).find((k) => k.endsWith('.yaml'))!;
  return parse(Buffer.from(s.data[key], 'base64').toString('utf8'));
}
/** not self-tested here, and why */
export const NOT_HERE: Record<string, string> = {
  'deploy-bad': 'builds and ships an image through deploy.sh: proven by make rollback-drill (step 7b)',
  'metric-label': 'a values-override with fixed values: covered by the values-override case',
  'terraform-drift': 'cloud only (Appendix A)',
  'terraform-interrupt': 'cloud only (Appendix A)',
};

export interface SelfTestResult {
  injector: string;
  ok: boolean;
  skipped?: string;
  detail: string;
  seconds: number;
}

export async function selfTest(kubeContext: string, o: { only?: string[]; nodes?: boolean; keep?: boolean; runner?: boolean }): Promise<{ injectors: SelfTestResult[]; runner: { experiment: string; ok: boolean; detail: string }[] }> {
  const log = (m: string) => process.stderr.write(`[chaos self-test] ${m}\n`);
  const results: SelfTestResult[] = [];
  const runnerResults: { experiment: string; ok: boolean; detail: string }[] = [];
  const stops: (() => void)[] = [];
  log(`installing chaos-target in ${NS}`);
  await helm(kubeContext, 'upgrade', '--install', 'chaos-target', 'chaos/target/chart', '-n', NS, '--create-namespace', '--wait', '--timeout=180s');
  await kubectl(kubeContext, 'label', '--overwrite', 'namespace', NS, 'app.kubernetes.io/part-of=eventpulse-chaos');
  const prom = await fetch('http://localhost:19090/-/ready', { signal: AbortSignal.timeout(2000) }).then(() => 'http://localhost:19090').catch(() => null);
  try {
    for (const name of [...Object.keys(CASES), ...Object.keys(NOT_HERE)]) {
      if (o.only && !o.only.includes(name)) continue;
      const t0 = Date.now();
      if (NOT_HERE[name]) {
        results.push({ injector: name, ok: true, skipped: NOT_HERE[name], detail: '', seconds: 0 });
        continue;
      }
      const c = CASES[name];
      if (c.nodes && !o.nodes) {
        results.push({ injector: name, ok: true, skipped: 'node injectors run with NODES=1 (they disturb the whole cluster)', detail: '', seconds: 0 });
        continue;
      }
      if (c.nodes && envOf(kubeContext) !== 'local') {
        results.push({ injector: name, ok: true, skipped: 'node self-tests run on k3d only', detail: '', seconds: 0 });
        continue;
      }
      const undos: Undo[] = [];
      const local: (() => void)[] = [];
      try {
        await until('two ready chaos-target pods', async () => (await livePods(kubeContext, NS, SEL)).filter((p) => p.ready).length === 2, 180);
        const [b, a] = await livePods(kubeContext, NS, SEL); // the injectors pick the oldest pod: b
        const aUrl = await forward(kubeContext, a.name, 19700, local);
        const bUrl = await forward(kubeContext, b.name, 19701, local);
        const h: Harness = {
          ctx: kubeContext,
          a: a.name,
          b: b.name,
          bIp: b.ip,
          probe: async () => getJson(`${aUrl}/probe?url=${encodeURIComponent(`http://${b.ip}:8080/ping`)}&timeout=3000`),
          du: async () => (await getJson(`${bUrl}/du`)).bytes,
          baseline: 0,
          undos,
          prom,
        };
        const base = [];
        for (let i = 0; i < 5; i++) base.push((await h.probe()).ms);
        h.baseline = base.sort((x, y) => x - y)[2];
        await c.before?.(h);
        const ctx: Ctx = { run: `selftest-${Date.now().toString(36)}`, kubeContext, env: envOf(kubeContext), deadlineS: 300, log, seq: 1 };
        const params = c.params();
        const inj = INJECTORS[name];
        const errs = inj.check(params);
        if (errs.length) throw new Error(`parameters: ${errs.join('; ')}`);
        const what = await inj.apply(ctx, params, async (u) => {
          undos.push(u);
        });
        await until(`${name}: effect`, () => c.effect(h), 120);
        for (const u of undos.reverse()) await undo(kubeContext, u);
        undos.length = 0;
        await until(`${name}: effect gone after the revert`, () => c.gone(h), 180);
        await c.after?.(h);
        results.push({ injector: name, ok: true, detail: what, seconds: Math.round((Date.now() - t0) / 1000) });
        log(`ok   ${name}: ${what}`);
      } catch (e) {
        for (const u of undos.reverse()) await undo(kubeContext, u).catch((x) => log(`revert failed: ${(x as Error).message}`));
        results.push({ injector: name, ok: false, detail: (e as Error).message.slice(0, 400), seconds: Math.round((Date.now() - t0) / 1000) });
        log(`FAIL ${name}: ${(e as Error).message.slice(0, 400)}`);
      } finally {
        for (const s of local) s();
      }
    }

    // the runner itself: an abort that reverts, a fault that recovers
    if (o.runner !== false && !o.only) {
      for (const id of ['self-test-abort', 'self-test-recover']) {
        try {
          const r = (await runExperiment(load(byId(id)), { kubeContext }))!;
          const back = (await livePods(kubeContext, NS, SEL)).filter((p) => p.ready).length === 2;
          const ok =
            id === 'self-test-abort'
              ? r.verdict.result === 'aborted' && r.verdict.as_expected && r.reverts_ok && back
              : r.verdict.result === 'confirmed' && r.mttd_s !== null && r.mttr_s !== null && r.reverts_ok;
          runnerResults.push({ experiment: id, ok, detail: `${r.verdict.result}; MTTD ${r.mttd_s ?? '-'} s, MTTR ${r.mttr_s ?? '-'} s; reverts ${r.reverts_ok ? 'ok' : 'FAILED'}; ${r.verdict.reasons.join('; ')}` });
        } catch (e) {
          runnerResults.push({ experiment: id, ok: false, detail: (e as Error).message.slice(0, 400) });
        }
        log(`${runnerResults[runnerResults.length - 1].ok ? 'ok  ' : 'FAIL'} runner ${id}: ${runnerResults[runnerResults.length - 1].detail}`);
      }
    }
  } finally {
    for (const s of stops) s();
    if (!o.keep) {
      log(`removing chaos-target and ${NS}`);
      await helm(kubeContext, 'uninstall', 'chaos-target', '-n', NS, '--wait').catch(() => {});
      await kubectl(kubeContext, 'delete', 'namespace', NS, '--ignore-not-found', '--wait=false').catch(() => {});
    }
  }
  const out = { generated_at: new Date().toISOString(), context: kubeContext, injectors: results, runner: runnerResults };
  if (!o.only) writeFileSync(resolve(ROOT, 'docs/generated/chaos-self-test.json'), `${JSON.stringify(out, null, 2)}\n`);
  return out;
}
