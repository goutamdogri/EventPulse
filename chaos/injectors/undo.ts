// Executes one registered revert (types.ts Undo). Idempotent: a revert of something already gone is a success,
// so `chaos revert-all` can run any number of times.
import { debugStop } from './debug.ts';
import { gone, helm, kubectl, sh } from './kube.ts';
import type { Undo } from './types.ts';

export async function undo(kubeContext: string, u: Undo): Promise<string> {
  const k = (...a: string[]) => kubectl(kubeContext, ...a);
  try {
    switch (u.kind) {
      case 'none':
        return `nothing to revert (${u.why})`;
      case 'helm-rollback': {
        const h = JSON.parse(await helm(kubeContext, '-n', u.ns, 'history', u.release, '--max', '1', '-o', 'json'));
        // the pipeline (deploy-bad) or an earlier revert-all may have rolled back already: same chart + values
        if (h[0] && h[0].revision !== u.revision && h[0].description?.startsWith(`Rollback to ${u.revision}`)) return `${u.ns}/${u.release} already rolled back to r${u.revision}`;
        await helm(kubeContext, '-n', u.ns, 'rollback', u.release, String(u.revision), '--wait', '--timeout=300s');
        return `helm rollback ${u.ns}/${u.release} to r${u.revision}`;
      }
      case 'uncordon':
        await k('uncordon', u.node);
        await k('annotate', 'node', u.node, 'chaos.eventpulse/run-');
        return `uncordoned ${u.node}`;
      case 'docker-start':
        await sh('docker', ['start', u.container]);
        return `docker start ${u.container}`;
      case 'ec2-start':
        await sh('aws', ['ec2', 'start-instances', '--region', u.region, '--instance-ids', u.instance]);
        return `started ${u.instance}`;
      case 'debug-stop':
        await debugStop(kubeContext, u.ns, u.pod, u.container);
        return `stopped ${u.ns}/${u.pod} ${u.container} (its revert ran)`;
      case 'delete':
        await k(...(u.ns ? ['-n', u.ns] : []), 'delete', u.resource, '--ignore-not-found');
        return `deleted ${u.resource}`;
      case 'scale':
        await k('-n', u.ns, 'scale', u.resource, `--replicas=${u.replicas}`);
        return `${u.ns}/${u.resource} back to ${u.replicas} replicas`;
      case 'annotate':
        await k('-n', u.ns, 'annotate', '--overwrite', u.resource, u.value === null ? `${u.key}-` : `${u.key}=${u.value}`);
        return `${u.ns}/${u.resource} ${u.key} ${u.value === null ? 'removed' : `= ${u.value}`}`;
      case 'patch':
        await k('-n', u.ns, 'patch', u.resource, '--type', 'merge', '-p', JSON.stringify(u.patch));
        return `${u.ns}/${u.resource} patched back`;
      case 'secret-data':
        await k('-n', u.ns, 'patch', 'secret', u.name, '--type', 'merge', '-p', JSON.stringify({ data: u.data }));
        return `${u.ns}/secret ${u.name} restored`;
      case 'command':
        await sh(u.cmd, u.args);
        return `${u.cmd} ${u.args.join(' ')} (${u.why})`;
    }
  } catch (e) {
    if (gone(e)) return `already gone (${u.kind})`;
    throw e;
  }
}
