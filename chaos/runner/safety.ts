// Safety (Stage 7 step 10.2, 10.5): the runner refuses
//   - a kube context not on the allow-list (CHAOS_CONTEXTS; default the local k3d cluster and the cloud-test one),
//   - an experiment not written for this environment,
//   - an injector that cannot run in this environment,
//   - a fault outside the blast radius: a namespace not listed, more pods or nodes than allowed, a cluster-wide fault
//     the file does not declare, anything in kube-system.
import { INJECTORS } from '../injectors/registry.ts';
import type { Env } from '../injectors/types.ts';
import type { Experiment } from './experiment.ts';

export const DEFAULT_CONTEXTS = ['k3d-eventpulse', 'eventpulse-cloud-test'];
export const NEVER = ['kube-system', 'kube-public', 'kube-node-lease'];

export const allowedContexts = (env: Record<string, string | undefined> = process.env): string[] =>
  (env.CHAOS_CONTEXTS ?? DEFAULT_CONTEXTS.join(',')).split(',').map((s) => s.trim()).filter(Boolean);

/** k3d-* is the laptop; anything else is the cloud */
export const envOf = (kubeContext: string): Env => (kubeContext.startsWith('k3d-') ? 'local' : 'cloud');

export function contextErrors(kubeContext: string, allow = allowedContexts()): string[] {
  return allow.includes(kubeContext) ? [] : [`kube context "${kubeContext}" is not on the allow-list (${allow.join(', ')}; CHAOS_CONTEXTS)`];
}

export function blastRadiusErrors(e: Experiment): string[] {
  const errs: string[] = [];
  const br = e.blast_radius;
  for (const ns of br.namespaces) if (NEVER.includes(ns)) errs.push(`blast radius includes ${ns}: never`);
  if (br.namespaces.length === 0 && !br.cluster_wide) errs.push('blast_radius.namespaces is empty: only for a cluster_wide fault');
  let pods = 0;
  let nodes = 0;
  e.inject.forEach((i, n) => {
    const { at: _a, action: _b, duration: _c, ...params } = i;
    const s = INJECTORS[i.action].scope(params);
    for (const ns of s.namespaces) {
      if (NEVER.includes(ns)) errs.push(`inject[${n}] ${i.action} targets ${ns}: never`);
      else if (!br.namespaces.includes(ns)) errs.push(`inject[${n}] ${i.action} targets namespace ${ns}, outside the blast radius (${br.namespaces.join(', ')})`);
    }
    if (s.clusterWide && !br.cluster_wide) errs.push(`inject[${n}] ${i.action} is cluster-wide: the blast radius must say cluster_wide: true`);
    pods += s.pods ?? 0;
    nodes += s.nodes ?? 0;
  });
  if (br.max_pods !== undefined && pods > br.max_pods) errs.push(`the faults touch ${pods} pods, the blast radius allows ${br.max_pods}`);
  if (nodes > 0 && br.max_nodes === undefined) errs.push(`the faults touch ${nodes} node(s): set blast_radius.max_nodes`);
  if (br.max_nodes !== undefined && nodes > br.max_nodes) errs.push(`the faults touch ${nodes} nodes, the blast radius allows ${br.max_nodes}`);
  return errs;
}

/** everything the runner checks before touching the cluster */
export function preflightErrors(e: Experiment, kubeContext: string, allow = allowedContexts()): string[] {
  const env = envOf(kubeContext);
  const errs = [...contextErrors(kubeContext, allow), ...blastRadiusErrors(e)];
  if (e.environments && !e.environments.includes(env)) errs.push(`${e.id} is written for ${e.environments.join(', ')}, the context is ${env}`);
  e.inject.forEach((i, n) => {
    if (!INJECTORS[i.action].envs.includes(env)) errs.push(`inject[${n}] ${i.action} cannot run in ${env}`);
  });
  return errs;
}
