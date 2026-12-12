// node-drain / node-stop (I2). The node is named, or found as the node of a pod (`of: {ns, selector}`: "the node
// that runs the Kafka controller").
//   node-drain  kubectl drain (PDBs respected: the drain blocks rather than break one); revert: uncordon
//   node-stop   local k3d: docker stop of the node's container (a hard node loss; revert: docker start).
//               cloud: EC2 stop of the node's instance (revert: start), or mode: terminate (a spot interruption:
//               the node group replaces it; nothing to revert)
import { kjson, kubectl, livePods, sh } from './kube.ts';
import { type Ctx, type Injector, oneOf, type Params, RUN_LABEL, str, target } from './types.ts';

async function nodeOf(ctx: Ctx, p: Params): Promise<string> {
  const n = str(p, 'node');
  if (n) return n;
  const t = target(p, 'of')!;
  const live = await livePods(ctx.kubeContext, t.ns, t.selector);
  if (!live[0]) throw new Error(`no running pod matches ${t.ns}/${t.selector}`);
  return live[0].node;
}
const nodeCheck = (p: Params) => (str(p, 'node') || target(p, 'of') ? [] : ['node: <name> or of: { ns, selector } is required']);
/** server nodes run the control plane on k3d: refused */
const control = (n: string) => /server|control-plane|master/.test(n);

export const nodeDrain: Injector = {
  name: 'node-drain',
  summary: 'cordon and drain a node (PDBs respected); revert: uncordon',
  envs: ['local', 'cloud'],
  check: (p) => [...nodeCheck(p), ...(str(p, 'node') && control(str(p, 'node')!) ? ['refusing a control-plane node'] : [])],
  scope: () => ({ namespaces: [], nodes: 1, clusterWide: true }),
  async apply(ctx, p, register) {
    const node = await nodeOf(ctx, p);
    if (control(node)) throw new Error(`refusing to drain the control-plane node ${node}`);
    await register({ kind: 'uncordon', node });
    await kubectl(ctx.kubeContext, 'annotate', '--overwrite', 'node', node, `${RUN_LABEL}=${ctx.run}`);
    await kubectl(ctx.kubeContext, 'drain', node, '--ignore-daemonsets', '--delete-emptydir-data', `--timeout=${Number(p.timeout_s ?? 300)}s`);
    return `drained ${node}`;
  },
};

export const nodeStop: Injector = {
  name: 'node-stop',
  summary: 'hard-stop a node: docker stop (k3d) / EC2 stop or terminate (cloud)',
  envs: ['local', 'cloud'],
  check: (p) => [...nodeCheck(p), ...oneOf(p, 'mode', ['stop', 'terminate'], false)],
  scope: () => ({ namespaces: [], nodes: 1, clusterWide: true }),
  async apply(ctx, p, register) {
    const node = await nodeOf(ctx, p);
    if (control(node)) throw new Error(`refusing to stop the control-plane node ${node}`);
    if (ctx.env === 'local') {
      // k3d: the node name is the container name (k3d-<cluster>-agent-<n>)
      await register({ kind: 'docker-start', container: node });
      await sh('docker', ['stop', node]);
      return `docker stop ${node}`;
    }
    const n = await kjson(ctx.kubeContext, 'get', 'node', node);
    const m = /^aws:\/\/\/([a-z0-9-]+)\/(i-[0-9a-f]+)$/.exec(n.spec.providerID ?? '');
    if (!m) throw new Error(`${node}: providerID ${n.spec.providerID} is not an EC2 instance`);
    const [, zone, instance] = m;
    const region = zone.replace(/[a-z]$/, '');
    if (p.mode === 'terminate') {
      await register({ kind: 'none', why: 'a terminated instance is replaced by its node group (spot interruption simulation)' });
      await sh('aws', ['ec2', 'terminate-instances', '--region', region, '--instance-ids', instance]);
      return `terminated ${instance} (${node})`;
    }
    await register({ kind: 'ec2-start', instance, region });
    await sh('aws', ['ec2', 'stop-instances', '--region', region, '--instance-ids', instance]);
    return `stopped ${instance} (${node})`;
  },
};
