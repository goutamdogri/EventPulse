// scale / pause-consumer (I11) and stop-component (I12).
//   scale           replicas of a Deployment / StatefulSet. A KEDA-scaled one is set through its ScaledObject's
//                   autoscaling.keda.sh/paused-replicas annotation (KEDA would undo a plain scale); an HPA-scaled
//                   one is refused (change its min/max with values-override). Revert: the replicas before / the
//                   annotation removed.
//   pause-consumer  a KEDA consumer paused at 0 replicas: lag grows, nothing is lost
//   stop-component  prometheus | alertmanager (their operator CRs' spec.replicas to 0) or any <kind>/<name>
//                   Deployment / StatefulSet: "who watches the watchers"
import { kjson, kubectl } from './kube.ts';
import { type Ctx, type Injector, type Params, str, type Undo } from './types.ts';

const KEDA_PAUSE = 'autoscaling.keda.sh/paused-replicas';

async function scaleTo(ctx: Ctx, ns: string, resource: string, replicas: number, register: (u: Undo) => Promise<void>): Promise<string> {
  const [kind, name] = resource.split('/');
  const so = (await kjson(ctx.kubeContext, '-n', ns, 'get', 'scaledobjects.keda.sh').catch(() => ({ items: [] }))).items.find((s: any) => s.spec.scaleTargetRef?.name === name);
  if (so) {
    const prev = so.metadata.annotations?.[KEDA_PAUSE] ?? null;
    await register({ kind: 'annotate', ns, resource: `scaledobject.keda.sh/${so.metadata.name}`, key: KEDA_PAUSE, value: prev });
    await kubectl(ctx.kubeContext, '-n', ns, 'annotate', '--overwrite', `scaledobject.keda.sh/${so.metadata.name}`, `${KEDA_PAUSE}=${replicas}`);
    return `${ns}/${name} paused at ${replicas} replicas (ScaledObject ${so.metadata.name})`;
  }
  const hpa = (await kjson(ctx.kubeContext, '-n', ns, 'get', 'hpa').catch(() => ({ items: [] }))).items.find((h: any) => h.spec.scaleTargetRef?.name === name);
  if (hpa) throw new Error(`${ns}/${name} is scaled by HPA ${hpa.metadata.name}: change its min/max with values-override instead`);
  const cur = await kjson(ctx.kubeContext, '-n', ns, 'get', `${kind}/${name}`);
  await register({ kind: 'scale', ns, resource, replicas: cur.spec.replicas ?? 1 });
  await kubectl(ctx.kubeContext, '-n', ns, 'scale', resource, `--replicas=${replicas}`);
  return `${ns}/${resource} ${cur.spec.replicas} -> ${replicas} replicas`;
}
const resourceCheck = (p: Params, k = 'resource') => (/^(deployment|statefulset)\/[a-z0-9-]+$/.test(str(p, k) ?? '') ? [] : [`${k}: deployment/<name> or statefulset/<name> is required`]);

export const scale: Injector = {
  name: 'scale',
  summary: 'set replicas (KEDA: paused-replicas); revert: the replicas before',
  envs: ['local', 'cloud'],
  check: (p) => [...(str(p, 'ns') ? [] : ['ns is required']), ...resourceCheck(p), ...(Number.isInteger(p.replicas) && (p.replicas as number) >= 0 ? [] : ['replicas: an integer >= 0'])],
  scope: (p) => ({ namespaces: [str(p, 'ns')!] }),
  apply: (ctx, p, register) => scaleTo(ctx, str(p, 'ns')!, str(p, 'resource')!, p.replicas as number, register),
};
export const pauseConsumer: Injector = {
  name: 'pause-consumer',
  summary: 'pause a KEDA consumer at 0 replicas (lag grows); revert: resume',
  envs: ['local', 'cloud'],
  check: (p) => [...(str(p, 'ns') ? [] : ['ns is required']), ...resourceCheck(p)],
  scope: (p) => ({ namespaces: [str(p, 'ns')!] }),
  apply: (ctx, p, register) => scaleTo(ctx, str(p, 'ns')!, str(p, 'resource')!, 0, register),
};

/** the operator CRs of kube-prometheus-stack (fullnameOverride kps) */
export const COMPONENTS: Record<string, { ns: string; resource: string }> = {
  prometheus: { ns: 'ep-observability', resource: 'prometheus.monitoring.coreos.com/kps-prometheus' },
  alertmanager: { ns: 'ep-observability', resource: 'alertmanager.monitoring.coreos.com/kps-alertmanager' },
};
export const stopComponent: Injector = {
  name: 'stop-component',
  summary: 'stop prometheus / alertmanager (operator CR replicas 0) or a Deployment / StatefulSet',
  envs: ['local', 'cloud'],
  check: (p) => (COMPONENTS[String(p.component)] ? [] : [...(str(p, 'ns') ? [] : ['ns is required for a Deployment / StatefulSet']), ...resourceCheck(p, 'component').map((e) => `${e} (or prometheus | alertmanager)`)]),
  scope: (p) => ({ namespaces: [COMPONENTS[String(p.component)]?.ns ?? str(p, 'ns')!], clusterWide: !!COMPONENTS[String(p.component)] }),
  async apply(ctx, p, register) {
    const c = COMPONENTS[String(p.component)];
    if (!c) return scaleTo(ctx, str(p, 'ns')!, String(p.component), 0, register);
    const cur = await kjson(ctx.kubeContext, '-n', c.ns, 'get', c.resource);
    await register({ kind: 'patch', ns: c.ns, resource: c.resource, patch: { spec: { replicas: cur.spec.replicas ?? 1 } } });
    await kubectl(ctx.kubeContext, '-n', c.ns, 'patch', c.resource, '--type', 'merge', '-p', JSON.stringify({ spec: { replicas: 0 } }));
    return `${p.component} stopped (${c.resource} replicas ${cur.spec.replicas ?? 1} -> 0)`;
  },
};
