// disk-fill (I5) and io-throttle (I6): inside the target container's filesystem (/proc/1/root of the shared process
// namespace, debug.ts --target), so the file lands on the volume mounted at `path`.
//   disk-fill    one file of `size`, or up to `percent` used, capped by `max_size`; revert: delete it
//   io-throttle  IO contention: `workers` loops writing and deleting 256 MiB with O_DIRECT on the volume; the
//                pod's IO-bound work slows while CPU and health checks look fine (a gray failure). A real cgroup
//                IO limit needs node access; this is the portable equivalent.
import { debugApply } from './debug.ts';
import { livePods } from './kube.ts';
import { int, type Injector, type Params, size, sizeBytes, str, target } from './types.ts';

export function fillScript(dir: string, run: string, o: { size?: string; percent?: number; maxSize: string }): { apply: string; revert: string } {
  const f = `/proc/1/root${dir.replace(/\/$/, '')}/chaos-fill-${run}`;
  const cap = Math.floor(sizeBytes(o.maxSize) / 1024);
  const kb = o.size
    ? `kb=${Math.floor(sizeBytes(o.size) / 1024)}`
    : // df -Pk: total and used of the volume; the KiB missing to reach percent
      `set -- $(df -Pk /proc/1/root${dir} | awk 'NR==2 {print $2, $3}'); kb=$(( $1 * ${o.percent} / 100 - $2 )); [ "$kb" -gt 0 ] || kb=0`;
  return {
    apply: `${kb}; [ "$kb" -gt ${cap} ] && kb=${cap}; echo "chaos: filling \${kb} KiB at ${f}"; fallocate -l "\${kb}KiB" ${f} 2>/dev/null || dd if=/dev/zero of=${f} bs=1024 count="$kb" 2>/dev/null`,
    revert: `rm -f ${f}`,
  };
}
export function ioScript(dir: string, run: string, workers: number): { apply: string; revert: string } {
  const f = `/proc/1/root${dir.replace(/\/$/, '')}/chaos-io-${run}`;
  return {
    apply: `: > /tmp/chaos-pids; for i in $(seq ${workers}); do (while :; do dd if=/dev/zero of=${f}-$i bs=1M count=256 oflag=direct 2>/dev/null; rm -f ${f}-$i; done) & echo $! >> /tmp/chaos-pids; done`,
    revert: `kill $(cat /tmp/chaos-pids) 2>/dev/null; sleep 1; rm -f ${f}-*`,
  };
}
const pathCheck = (p: Params) => (str(p, 'path')?.startsWith('/') ? [] : ['path: the absolute mount path of the volume in the target container is required']);
const containerCheck = (p: Params) => (target(p)?.container ? [] : ['target.container is required (the container whose volume is filled)']);

export const diskFill: Injector = {
  name: 'disk-fill',
  summary: 'fill the volume at `path` (size, or up to percent used; capped by max_size); revert: delete the file',
  envs: ['local', 'cloud'],
  check: (p) => [
    ...(target(p) ? [] : ['target: { ns, selector, container } is required']),
    ...containerCheck(p),
    ...pathCheck(p),
    ...((p.size !== undefined) === (p.percent !== undefined) ? ['exactly one of size ("2Gi") or percent (1-99) is required'] : []),
    ...(p.size !== undefined && !size(p.size) ? ['size: e.g. "512Mi"'] : []),
    ...(p.percent !== undefined && !(Number.isInteger(p.percent) && (p.percent as number) > 0 && (p.percent as number) < 100) ? ['percent: an integer 1-99'] : []),
    ...(size(p.max_size) ? [] : ['max_size: the bound, e.g. "4Gi", is required']),
  ],
  scope: (p) => ({ namespaces: [target(p)!.ns], pods: 1 }),
  async apply(ctx, p, register) {
    const t = target(p)!;
    const v = (await livePods(ctx.kubeContext, t.ns, t.selector))[0];
    if (!v) throw new Error(`no running pod matches ${t.ns}/${t.selector}`);
    const s = fillScript(String(p.path), ctx.run, { size: str(p, 'size'), percent: p.percent as number | undefined, maxSize: String(p.max_size) });
    await debugApply(ctx, { ns: t.ns, pod: v.name, container: t.container, profile: 'sysadmin', ...s }, register);
    return `filled ${p.size ?? `${p.percent}%`} (max ${p.max_size}) of ${p.path} in ${t.ns}/${v.name}`;
  },
};
export const ioThrottle: Injector = {
  name: 'io-throttle',
  summary: 'IO contention on the volume at `path` (O_DIRECT write loops)',
  envs: ['local', 'cloud'],
  check: (p) => [...(target(p) ? [] : ['target: { ns, selector, container } is required']), ...containerCheck(p), ...pathCheck(p)],
  scope: (p) => ({ namespaces: [target(p)!.ns], pods: 1 }),
  async apply(ctx, p, register) {
    const t = target(p)!;
    const v = (await livePods(ctx.kubeContext, t.ns, t.selector))[0];
    if (!v) throw new Error(`no running pod matches ${t.ns}/${t.selector}`);
    const workers = int(p, 'workers', 2);
    await debugApply(ctx, { ns: t.ns, pod: v.name, container: t.container, profile: 'sysadmin', ...ioScript(String(p.path), ctx.run, workers) }, register);
    return `${workers} IO writers on ${p.path} in ${t.ns}/${v.name}`;
  },
};
