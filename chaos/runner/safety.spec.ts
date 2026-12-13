import type { Experiment } from './experiment.ts';
import { allowedContexts, blastRadiusErrors, contextErrors, envOf, preflightErrors } from './safety.ts';

const exp = (over: Partial<Experiment> = {}): Experiment => ({
  id: 'I1-x',
  title: 't',
  status: 'ready',
  hypothesis: 'a hypothesis long enough to pass',
  environments: ['local'],
  steady_state: [{ name: 'x', promql: 'up', min: 1 }],
  load: { rate: 1, duration: '5m' },
  blast_radius: { namespaces: ['ep-app'], max_pods: 1 },
  inject: [{ at: '1m', action: 'pod-kill', target: { ns: 'ep-app', selector: 'a=b' } }],
  abort: [],
  expect: { alerts: [], recover_within: '60s', audit: 'none' },
  ...over,
});

describe('safety (step 10.5)', () => {
  it('refuses an unknown kube context', () => {
    expect(contextErrors('k3d-eventpulse')).toEqual([]);
    expect(contextErrors('prod-eks')[0]).toMatch(/not on the allow-list/);
    expect(allowedContexts({ CHAOS_CONTEXTS: 'a, b' })).toEqual(['a', 'b']);
    expect(envOf('k3d-eventpulse')).toBe('local');
    expect(envOf('eventpulse-cloud-test')).toBe('cloud');
  });
  it('refuses a fault outside the blast radius', () => {
    expect(blastRadiusErrors(exp())).toEqual([]);
    expect(blastRadiusErrors(exp({ inject: [{ at: '1m', action: 'pod-kill', target: { ns: 'ep-data', selector: 'a=b' } }] }))).toEqual(['inject[0] pod-kill targets namespace ep-data, outside the blast radius (ep-app)']);
    expect(blastRadiusErrors(exp({ inject: [{ at: '1m', action: 'pod-kill', target: { ns: 'ep-app', selector: 'a=b' }, count: 3 }] }))).toEqual(['the faults touch 3 pods, the blast radius allows 1']);
    expect(blastRadiusErrors(exp({ blast_radius: { namespaces: ['kube-system'] }, inject: [{ at: '1m', action: 'pod-kill', target: { ns: 'kube-system', selector: 'a=b' } }] }))).toEqual(['blast radius includes kube-system: never', 'inject[0] pod-kill targets kube-system: never']);
  });
  it('cluster-wide and node faults must be declared', () => {
    const drain = { at: '1m', action: 'node-drain', node: 'k3d-eventpulse-agent-0' };
    expect(blastRadiusErrors(exp({ inject: [drain] }))).toEqual(['inject[0] node-drain is cluster-wide: the blast radius must say cluster_wide: true', 'the faults touch 1 node(s): set blast_radius.max_nodes']);
    expect(blastRadiusErrors(exp({ inject: [drain], blast_radius: { namespaces: ['ep-app'], cluster_wide: true, max_nodes: 1 } }))).toEqual([]);
    expect(blastRadiusErrors(exp({ blast_radius: { namespaces: [] }, inject: [{ at: '1m', action: 'terraform-drift', env: 'cloud-test', region: 'x' }] }))).toEqual([
      'blast_radius.namespaces is empty: only for a cluster_wide fault',
      'inject[0] terraform-drift is cluster-wide: the blast radius must say cluster_wide: true',
    ]);
  });
  it('preflight: environment of the file and of each injector', () => {
    expect(preflightErrors(exp(), 'k3d-eventpulse')).toEqual([]);
    expect(preflightErrors(exp(), 'eventpulse-cloud-test')).toEqual(['I1-x is written for local, the context is cloud']);
    expect(preflightErrors(exp({ environments: ['local', 'cloud'], inject: [{ at: '1m', action: 'deploy-bad', mode: 'slow' }] }), 'eventpulse-cloud-test')).toEqual(['inject[0] deploy-bad cannot run in cloud']);
    expect(preflightErrors(exp(), 'other')[0]).toMatch(/allow-list/);
  });
});
