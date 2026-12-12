// net-delay / net-loss / net-partition (I3, I4): tc netem and iptables inside the pod's network namespace
// (debug.ts). `to: {ns, selector}` limits the fault to traffic towards those pods and the ClusterIPs of their
// Services (a pod sees the ClusterIP as the destination: the DNAT happens on the node); without `to`, all of the
// pod's egress. netem acts on egress: the delay is added to what the target sends (requests and responses alike).
import { debugApply } from './debug.ts';
import { destinationIps, livePods } from './kube.ts';
import { type Ctx, int, type Injector, oneOf, type Params, percent, tcTime, target, type Undo } from './types.ts';

const DEV = 'eth0';

/** the tc commands (pure, unit-tested): a prio qdisc whose band 3 carries netem, filters sending `ips` to it */
export function tcScript(netem: string, ips: string[]): { apply: string; revert: string } {
  const revert = `tc qdisc del dev ${DEV} root 2>/dev/null || true`;
  if (ips.length === 0) return { apply: `tc qdisc add dev ${DEV} root netem ${netem}`, revert };
  const filters = ips.map((ip) => `tc filter add dev ${DEV} protocol ip parent 1:0 prio 1 u32 match ip dst ${ip}/32 flowid 1:3`);
  return { apply: [`tc qdisc add dev ${DEV} root handle 1: prio`, `tc qdisc add dev ${DEV} parent 1:3 handle 30: netem ${netem}`, ...filters].join(' && '), revert };
}
/** iptables DROP (a black hole: timeouts) or REJECT (fast connection refused) both ways for `ips` (pure) */
export function partitionScript(ips: string[], mode: 'drop' | 'reject'): { apply: string; revert: string } {
  const j = mode === 'drop' ? 'DROP' : 'REJECT';
  const rules = ips.flatMap((ip) => [`OUTPUT -d ${ip} -j ${j}`, `INPUT -s ${ip} -j ${j}`]);
  return {
    apply: rules.map((r) => `iptables -I ${r}`).join(' && '),
    revert: rules.map((r) => `iptables -D ${r} 2>/dev/null`).join('; ') + '; true',
  };
}

async function eachPod(ctx: Ctx, p: Params, register: (u: Undo) => Promise<void>, build: (ips: string[]) => { apply: string; revert: string }, what: string): Promise<string> {
  const t = target(p)!;
  const to = target(p, 'to');
  const ips = to ? await destinationIps(ctx.kubeContext, to.ns, to.selector) : [];
  if (to && ips.length === 0) throw new Error(`no destination IP for ${to.ns}/${to.selector}`);
  const victims = (await livePods(ctx.kubeContext, t.ns, t.selector)).slice(0, int(p, 'count', 1));
  if (victims.length === 0) throw new Error(`no running pod matches ${t.ns}/${t.selector}`);
  const s = build(ips);
  for (const v of victims) {
    await debugApply(ctx, { ns: t.ns, pod: v.name, profile: 'netadmin', ...s }, register);
    ctx.seq++;
  }
  return `${what} on ${victims.map((v) => v.name).join(', ')}${to ? ` towards ${to.ns}/${to.selector} (${ips.length} IPs)` : ' (all egress)'}`;
}
const common = (p: Params) => [...(target(p) ? [] : ['target: { ns, selector } is required']), ...(p.to !== undefined && !target(p, 'to') ? ['to: { ns, selector } when given'] : [])];
const scope = (p: Params) => ({ namespaces: [target(p)!.ns], pods: int(p, 'count', 1) });

export const netDelay: Injector = {
  name: 'net-delay',
  summary: 'tc netem delay (+ jitter) on a pod\'s egress, optionally only towards a dependency',
  envs: ['local', 'cloud'],
  check: (p) => [...common(p), ...(tcTime(p.delay) ? [] : ['delay: e.g. "200ms" is required']), ...(p.jitter !== undefined && !tcTime(p.jitter) ? ['jitter: e.g. "20ms"'] : [])],
  scope,
  apply: (ctx, p, register) => eachPod(ctx, p, register, (ips) => tcScript(`delay ${p.delay}${p.jitter ? ` ${p.jitter}` : ''}`, ips), `delay ${p.delay}`),
};
export const netLoss: Injector = {
  name: 'net-loss',
  summary: 'tc netem packet loss on a pod\'s egress, optionally only towards a dependency',
  envs: ['local', 'cloud'],
  check: (p) => [...common(p), ...(percent(p.loss) ? [] : ['loss: e.g. "1%" is required'])],
  scope,
  apply: (ctx, p, register) => eachPod(ctx, p, register, (ips) => tcScript(`loss ${p.loss}`, ips), `loss ${p.loss}`),
};
export const netPartition: Injector = {
  name: 'net-partition',
  summary: 'iptables DROP / REJECT between a pod and a dependency, both ways',
  envs: ['local', 'cloud'],
  check: (p) => [...common(p), ...(target(p, 'to') ? [] : ['to: { ns, selector } is required (what to cut the pod off from)']), ...oneOf(p, 'mode', ['drop', 'reject'], false)],
  scope,
  apply: (ctx, p, register) => eachPod(ctx, p, register, (ips) => partitionScript(ips, p.mode === 'reject' ? 'reject' : 'drop'), `partition (${p.mode ?? 'drop'})`),
};
