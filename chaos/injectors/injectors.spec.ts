import { misroute } from './alerting.ts';
import { deadManScript, debugName } from './debug.ts';
import { fillScript, ioScript } from './disk.ts';
import { setArgs } from './helm.ts';
import { partitionScript, tcScript } from './net.ts';
import { INJECTORS } from './registry.ts';
import { cpuScript } from './stress.ts';

const T = { ns: 'ep-app', selector: 'app.kubernetes.io/name=ingest-api' };

describe('injectors (step 10.3)', () => {
  it('the registry has every action of the schema, each with a summary and an environment', async () => {
    const schema = (await import('../schema/experiment.schema.json', { with: { type: 'json' } })).default as any;
    expect(Object.keys(INJECTORS).sort()).toEqual([...schema.properties.inject.items.properties.action.enum].sort());
    for (const i of Object.values(INJECTORS)) expect(i.summary.length > 10 && i.envs.length > 0).toBe(true);
  });
  it('parameter checks', () => {
    expect(INJECTORS['pod-kill'].check({ target: T })).toEqual([]);
    expect(INJECTORS['pod-kill'].check({})).toEqual(['target: { ns, selector[, container] } is required']);
    expect(INJECTORS['net-delay'].check({ target: T, delay: '200ms', jitter: '20ms' })).toEqual([]);
    expect(INJECTORS['net-loss'].check({ target: T, loss: '101%' })).toEqual(['loss: e.g. "1%" is required']);
    expect(INJECTORS['net-partition'].check({ target: T })).toEqual(['to: { ns, selector } is required (what to cut the pod off from)']);
    expect(INJECTORS['disk-fill'].check({ target: { ...T, container: 'c' }, path: '/data', size: '1Gi', percent: 50, max_size: '2Gi' })).toEqual(['exactly one of size ("2Gi") or percent (1-99) is required']);
    expect(INJECTORS['disk-fill'].check({ target: T, path: 'data', percent: 90 })).toEqual(['target.container is required (the container whose volume is filled)', 'path: the absolute mount path of the volume in the target container is required', 'max_size: the bound, e.g. "4Gi", is required']);
    expect(INJECTORS['values-override'].check({ release: 'ingest-api' })).toEqual(['set: { path: value } or set_string is required']);
    expect(INJECTORS.scale.check({ ns: 'a', resource: 'pod/x', replicas: -1 })).toEqual(['resource: deployment/<name> or statefulset/<name> is required', 'replicas: an integer >= 0']);
    expect(INJECTORS['stop-component'].check({ component: 'prometheus' })).toEqual([]);
    expect(INJECTORS['node-drain'].check({ node: 'k3d-eventpulse-server-0' })).toEqual(['refusing a control-plane node']);
    expect(INJECTORS['deploy-bad'].check({ mode: 'oops' })[0]).toMatch(/mode must be one of/);
    expect(INJECTORS['terraform-drift'].check({ env: 'cloud-test', region: 'ap-south-1', role: 'k3s-server' })).toEqual([]);
    expect(INJECTORS['terraform-drift'].check({ env: 'cloud-test', region: 'ap-south-1', role: 'worker' })[0]).toMatch(/role must be one of/);
  });
  it('the dead man\'s switch: apply, marker, sleep with its pid, revert on the way out', () => {
    const s = deadManScript('tc qdisc add dev eth0 root netem delay 1s', 'tc qdisc del dev eth0 root || true', 600);
    expect(s.split('\n')).toEqual([
      'set -u',
      'revert() { tc qdisc del dev eth0 root || true; }',
      '( tc qdisc add dev eth0 root netem delay 1s ) || { echo "chaos: apply failed" >&2; revert; exit 3; }',
      'touch /tmp/chaos-applied',
      'sleep 600 & echo $! > /tmp/chaos-sleep.pid',
      'wait',
      'revert',
      'echo "chaos: reverted"',
    ]);
    expect(debugName('20261220-101500-i1-pod-kill', 3)).toBe('chaos-0i1podkill-3'); // the run id's last 10 alphanumerics
    expect(debugName('20261220-101500-i1-pod-kill', 3)).toMatch(/^chaos-[a-z0-9]{1,10}-3$/);
  });
  it('tc: all egress, or only towards the given IPs (prio band 3)', () => {
    expect(tcScript('delay 200ms', [])).toEqual({ apply: 'tc qdisc add dev eth0 root netem delay 200ms', revert: 'tc qdisc del dev eth0 root 2>/dev/null || true' });
    expect(tcScript('loss 1%', ['10.0.0.1', '10.43.0.5']).apply).toBe(
      'tc qdisc add dev eth0 root handle 1: prio && tc qdisc add dev eth0 parent 1:3 handle 30: netem loss 1% && tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst 10.0.0.1/32 flowid 1:3 && tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst 10.43.0.5/32 flowid 1:3',
    );
  });
  it('iptables partition both ways, idempotent revert', () => {
    expect(partitionScript(['10.0.0.1'], 'drop')).toEqual({ apply: 'iptables -I OUTPUT -d 10.0.0.1 -j DROP && iptables -I INPUT -s 10.0.0.1 -j DROP', revert: 'iptables -D OUTPUT -d 10.0.0.1 -j DROP 2>/dev/null; iptables -D INPUT -s 10.0.0.1 -j DROP 2>/dev/null; true' });
    expect(partitionScript(['10.0.0.1'], 'reject').apply).toContain('-j REJECT');
  });
  it('disk fill: a size capped by max_size, or a percentage of the volume', () => {
    const s = fillScript('/var/lib/clickhouse/', 'r1', { size: '64Mi', maxSize: '32Mi' });
    expect(s.apply).toContain('kb=65536; [ "$kb" -gt 32768 ] && kb=32768;');
    expect(s.apply).toContain('/proc/1/root/var/lib/clickhouse/chaos-fill-r1');
    expect(s.revert).toBe('rm -f /proc/1/root/var/lib/clickhouse/chaos-fill-r1');
    expect(fillScript('/data', 'r1', { percent: 95, maxSize: '1Gi' }).apply).toContain('kb=$(( $1 * 95 / 100 - $2 ))');
    expect(ioScript('/data', 'r1', 2).revert).toContain('rm -f /proc/1/root/data/chaos-io-r1-*');
    expect(cpuScript(3).apply).toContain('seq 3');
  });
  it('helm --set arguments', () => {
    expect(setArgs({ 'preStop.sleepSeconds': 0 }, { 'env.SHUTDOWN_DEADLINE_MS': 1 })).toEqual(['--set', 'preStop.sleepSeconds=0', '--set-string', 'env.SHUTDOWN_DEADLINE_MS=1']);
  });
  it('alert misroute: every route to pager, recursively; refuses an unknown receiver', () => {
    const cfg = { route: { receiver: 'tickets', routes: [{ receiver: 'pager' }, { receiver: 'x', routes: [{ receiver: 'pager' }] }] }, receivers: [{ name: 'pager' }, { name: 'blackhole' }] };
    const { config, changed } = misroute(cfg, 'pager', 'blackhole');
    expect(changed).toBe(2);
    expect(JSON.stringify(config)).not.toContain('"receiver":"pager"');
    expect(JSON.stringify(cfg)).toContain('"receiver":"pager"'); // not mutated
    expect(() => misroute(cfg, 'pager', 'nowhere')).toThrow(/no receiver/);
  });
});
