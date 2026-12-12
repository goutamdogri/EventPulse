// pod-kill (I1): delete pods of a selector, gracefully (SIGTERM, the pod's grace period) or by force (SIGKILL, no
// grace: a crash). Nothing to revert: the controller (Deployment, StatefulSet, Strimzi) replaces them; the runner
// measures how long that takes.
import { kubectl, livePods } from './kube.ts';
import { int, type Injector, needTarget, target } from './types.ts';

export const podKill: Injector = {
  name: 'pod-kill',
  summary: 'delete N pods of a selector (graceful, or --force --grace-period=0)',
  envs: ['local', 'cloud'],
  check: (p) => [...needTarget(p), ...(p.count !== undefined && (!Number.isInteger(p.count) || (p.count as number) < 1) ? ['count must be an integer >= 1'] : []), ...(p.force !== undefined && typeof p.force !== 'boolean' ? ['force must be a boolean'] : [])],
  scope: (p) => ({ namespaces: [target(p)!.ns], pods: int(p, 'count', 1) }),
  async apply(ctx, p, register) {
    const t = target(p)!;
    const count = int(p, 'count', 1);
    const live = await livePods(ctx.kubeContext, t.ns, t.selector);
    if (live.length === 0) throw new Error(`no running pod matches ${t.ns}/${t.selector}`);
    const victims = live.slice(0, count);
    await register({ kind: 'none', why: 'the controller recreates deleted pods' });
    const force = p.force === true ? ['--force', '--grace-period=0'] : [];
    await kubectl(ctx.kubeContext, '-n', t.ns, 'delete', 'pod', ...victims.map((v) => v.name), '--wait=false', ...force);
    return `deleted ${victims.map((v) => `${t.ns}/${v.name} (${v.node})`).join(', ')}${force.length ? ' by force' : ''}`;
  },
};
