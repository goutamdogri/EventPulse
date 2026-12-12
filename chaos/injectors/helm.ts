// values-override (I8-I11), metric-label (I12), deploy-bad (I7): a temporary Helm release change, reverted by
// `helm rollback` to the revision that ran before (recorded before the change).
import { helm, kjson, ROOT, sh } from './kube.ts';
import { type Ctx, type Injector, oneOf, type Params, str, type Undo } from './types.ts';

async function revision(ctx: Ctx, ns: string, release: string): Promise<number> {
  const h = JSON.parse(await helm(ctx.kubeContext, '-n', ns, 'history', release, '--max', '1', '-o', 'json'));
  if (!h[0]) throw new Error(`no Helm release ${ns}/${release}`);
  if (h[0].status !== 'deployed') throw new Error(`${ns}/${release} revision ${h[0].revision} is ${h[0].status}: settle it first`);
  return h[0].revision;
}

/** `--set` / `--set-string` arguments for a values map (pure) */
export function setArgs(set: Record<string, unknown> = {}, setString: Record<string, unknown> = {}): string[] {
  const out: string[] = [];
  for (const [k, v] of Object.entries(set)) out.push('--set', `${k}=${typeof v === 'object' ? JSON.stringify(v) : String(v)}`);
  for (const [k, v] of Object.entries(setString)) out.push('--set-string', `${k}=${String(v)}`);
  return out;
}

async function override(ctx: Ctx, p: Params, register: (u: Undo) => Promise<void>, set: Record<string, unknown>, setString: Record<string, unknown>): Promise<string> {
  const release = str(p, 'release')!;
  const ns = str(p, 'ns') ?? 'ep-app';
  const chart = str(p, 'chart') ?? `deploy/helm/${release}`;
  const rev = await revision(ctx, ns, release);
  await register({ kind: 'helm-rollback', ns, release, revision: rev });
  const wait = p.wait === false ? [] : ['--wait', `--timeout=${Number(p.timeout_s ?? 300)}s`];
  await helm(ctx.kubeContext, '-n', ns, 'upgrade', release, chart, '--reuse-values', ...setArgs(set, setString), ...wait, '--description', `chaos run ${ctx.run}`);
  return `${ns}/${release} r${rev} + ${JSON.stringify({ ...set, ...setString })}`;
}
const releaseCheck = (p: Params) => (str(p, 'release') ? [] : ['release is required (a Helm release; chart defaults to deploy/helm/<release>)']);
const releaseScope = (p: Params) => ({ namespaces: [str(p, 'ns') ?? 'ep-app'] });

export const valuesOverride: Injector = {
  name: 'values-override',
  summary: 'a temporary Helm values change (limits, probes, preStop, scaler settings); revert: helm rollback',
  envs: ['local', 'cloud'],
  check: (p) => [
    ...releaseCheck(p),
    ...(p.set === undefined && p.set_string === undefined ? ['set: { path: value } or set_string is required'] : []),
    ...(p.set !== undefined && (typeof p.set !== 'object' || p.set === null) ? ['set must be a map'] : []),
    ...(p.set_string !== undefined && (typeof p.set_string !== 'object' || p.set_string === null) ? ['set_string must be a map'] : []),
  ],
  scope: releaseScope,
  apply: (ctx, p, register) => override(ctx, p, register, (p.set as Record<string, unknown>) ?? {}, (p.set_string as Record<string, unknown>) ?? {}),
};

// METRICS_TENANT_LABELS=on and a high TENANT_LABEL_MAX on a service: one series per tenant on its hot metrics
// (packages/metrics). The load must then spread over many tenants (`TENANTS` of the experiment's load).
export const metricLabel: Injector = {
  name: 'metric-label',
  summary: 'per-tenant labels on a service\'s hot metrics (METRICS_TENANT_LABELS=on, TENANT_LABEL_MAX)',
  envs: ['local', 'cloud'],
  check: (p) => [...releaseCheck(p), ...(p.max !== undefined && !Number.isInteger(p.max) ? ['max: an integer (TENANT_LABEL_MAX)'] : [])],
  scope: releaseScope,
  apply: (ctx, p, register) => override(ctx, p, register, {}, { 'env.METRICS_TENANT_LABELS': 'on', 'env.TENANT_LABEL_MAX': String(p.max ?? 100000) }),
};

// A bad ingest-api build (the BAD_MODE images of step 7b) through the real pipeline (scripts/k8s/deploy.sh: rollout
// watcher, smoke, bake, automatic rollback), started in the background so the experiment watches it under its own
// load. The revert rolls ingest-api back to the revision before, if the pipeline has not already.
export const deployBad: Injector = {
  name: 'deploy-bad',
  summary: 'ship a BAD_MODE ingest-api build through scripts/k8s/deploy.sh (7b); revert: helm rollback',
  envs: ['local'],
  check: (p) => oneOf(p, 'mode', ['crashloop', 'notready', 'slow', 'errors', 'leak']),
  scope: () => ({ namespaces: ['ep-app'] }),
  async apply(ctx, p, register) {
    const rev = await revision(ctx, 'ep-app', 'ingest-api');
    await register({ kind: 'helm-rollback', ns: 'ep-app', release: 'ingest-api', revision: rev });
    const d = await kjson(ctx.kubeContext, '-n', 'ep-app', 'get', 'deploy', 'ingest-api');
    const current = String(d.spec.template.spec.containers[0].image).replace(/@sha256:.*$/, '').replace(/.*:/, '');
    // build + push (skippable), then the pipeline in the background; its log in .run/chaos/
    const env = { MODE: String(p.mode), CURRENT: current, SKIP_BUILD: p.build === false ? '1' : '0', EP_KUBE_CONTEXT: ctx.kubeContext, RUN: ctx.run };
    await sh('bash', [`${ROOT}/chaos/injectors/deploy-bad.sh`, 'build'], { env });
    const { spawn } = await import('node:child_process');
    const child = spawn('bash', [`${ROOT}/chaos/injectors/deploy-bad.sh`, 'deploy'], { cwd: ROOT, env: { ...process.env, ...env }, stdio: 'ignore', detached: true });
    child.unref();
    return `deploying ingest-api ${current}-bad-${p.mode} through deploy.sh (pid ${child.pid}; log .run/chaos/${ctx.run}/deploy-bad.log)`;
  },
};
