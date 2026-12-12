import { stringify } from 'yaml';
import { bytes, check, cpu, seconds } from './config-check.ts';

// a minimal rendered environment: ingest-api behind Envoy, one consumer, the quota
function deployment(name: string, o: { preStop?: number; grace?: number; maxUnavailable?: number | string; readiness?: boolean; replicas?: number; cpu?: string; deadlineMs?: string } = {}) {
  return {
    kind: 'Deployment',
    metadata: { name, labels: { 'app.kubernetes.io/part-of': 'eventpulse', 'app.kubernetes.io/name': name } },
    spec: {
      replicas: o.replicas ?? 2,
      strategy: { type: 'RollingUpdate', rollingUpdate: { maxSurge: 1, maxUnavailable: o.maxUnavailable ?? 0 } },
      template: {
        spec: {
          terminationGracePeriodSeconds: o.grace ?? 40,
          containers: [
            {
              name,
              env: o.deadlineMs ? [{ name: 'SHUTDOWN_DEADLINE_MS', value: o.deadlineMs }] : [],
              resources: { requests: { cpu: o.cpu ?? '500m', memory: '192Mi' } },
              lifecycle: { preStop: { sleep: { seconds: o.preStop ?? 8 } } },
              ...(o.readiness === false ? {} : { readinessProbe: { httpGet: { path: '/readyz' }, periodSeconds: 2 } }),
            },
          ],
        },
      },
    },
  };
}
const pdb = (name: string, maxUnavailable = 1) => ({ kind: 'PodDisruptionBudget', metadata: { name }, spec: { maxUnavailable, selector: { matchLabels: { 'app.kubernetes.io/name': name } } } });
function envoy(o: { idle?: string; retryOn?: string; respectTtl?: boolean } = {}) {
  const cfg = {
    static_resources: {
      listeners: [{ filter_chains: [{ filters: [{ typed_config: { route_config: { virtual_hosts: [{ routes: [{ match: { prefix: '/v1/events' }, route: { cluster: 'ingest', retry_policy: { retry_on: o.retryOn ?? 'connect-failure,refused-stream,reset-before-request' } } }] }] } } }] }] }],
      clusters: [
        {
          name: 'ingest',
          cluster_type: { typed_config: { dns_refresh_rate: '1s', respect_dns_ttl: o.respectTtl ?? true } },
          load_assignment: { endpoints: [{ lb_endpoints: [{ endpoint: { address: { socket_address: { address: 'ingest-api-headless', port_value: 8000 } } } }] }] },
          typed_extension_protocol_options: { h: { common_http_protocol_options: { idle_timeout: o.idle ?? '60s' } } },
        },
      ],
    },
  };
  return { kind: 'ConfigMap', metadata: { name: 'envoy' }, data: { 'envoy.yaml': stringify(cfg) } };
}
const quota = (cpuHard = '6', memHard = '10Gi') => ({ kind: 'ResourceQuota', metadata: { name: 'budget', namespace: 'ep-app' }, spec: { hard: { 'requests.cpu': cpuHard, 'requests.memory': memHard } } });
const env = (over: Record<string, unknown> = {}) => [
  (over.ingest as object) ?? deployment('ingest-api'),
  pdb('ingest-api'),
  (over.consumer as object) ?? deployment('processor', { replicas: 1 }),
  (over.envoy as object) ?? envoy(),
  (over.quota as object) ?? quota(),
];
const broken = (docs: unknown[]) => check(docs).filter((f) => !f.ok).map((f) => `${f.rule} ${f.subject}`);

describe('rollout config check (step 9.2: the cooperating settings)', () => {
  it('a correct environment passes every rule', () => {
    expect(broken(env())).toEqual([]);
    expect(check(env()).map((f) => f.rule.split(' ')[0]).sort()).toEqual(expect.arrayContaining(['R1', 'R2', 'R3', 'R4', 'R5', 'R6', 'R7', 'R8']));
  });
  it('R1: maxUnavailable above 0 removes a pod before its replacement is ready', () => {
    expect(broken(env({ ingest: deployment('ingest-api', { maxUnavailable: 1 }) }))).toEqual(['R1 strategy ingest-api']);
  });
  it('R2: a preStop shorter than the DNS TTL + propagation leaves Envoy sending to a closing pod (the negative control)', () => {
    expect(broken(env({ ingest: deployment('ingest-api', { preStop: 0 }) }))).toEqual(['R2 propagation ingest-api']);
    expect(broken(env({ ingest: deployment('ingest-api', { preStop: 6 }) }))).toEqual(['R2 propagation ingest-api']);
    // Envoy not respecting the TTL: its refresh rate (1 s) is the bound: 3 s
    expect(broken(env({ ingest: deployment('ingest-api', { preStop: 3 }), envoy: envoy({ respectTtl: false }) }))).toEqual([]);
  });
  it('R3: a grace period that does not cover preStop + the shutdown deadline means SIGKILL while draining', () => {
    expect(broken(env({ consumer: deployment('processor', { replicas: 1, grace: 30 }) }))).toEqual(['R3 grace processor']);
    expect(broken(env({ consumer: deployment('processor', { replicas: 1, grace: 30, deadlineMs: '15000' }) }))).toEqual([]);
  });
  it('R4: no readiness probe', () => {
    expect(broken(env({ consumer: deployment('processor', { replicas: 1, readiness: false }) }))).toEqual(['R4 readiness processor']);
  });
  it('R5: a multi-replica Deployment without a PDB', () => {
    expect(broken([deployment('ingest-api'), envoy(), quota()])).toEqual(['R5 pdb ingest-api']);
  });
  it('R6: Envoy keeping idle upstream connections longer than Node does', () => {
    expect(broken(env({ envoy: envoy({ idle: '70s' }) }))).toEqual(['R6 keep-alive envoy cluster ingest']);
  });
  it('R7: retrying a POST after it may have reached the app', () => {
    expect(broken(env({ envoy: envoy({ retryOn: '5xx,connect-failure,reset-before-request' }) }))).toEqual(['R7 retries envoy route -> ingest']);
    expect(broken(env({ envoy: envoy({ retryOn: 'connect-failure' }) }))).toEqual(['R7 retries envoy route -> ingest']);
  });
  it('R8: a quota too small for one surge pod per Deployment', () => {
    // ingest 2 + 1 surge, processor 1 + 1 surge: 5 x 500m = 2.5 CPU
    expect(broken(env({ quota: quota('2.4') }))).toEqual(['R8 capacity ep-app quota']);
    expect(broken(env({ quota: quota('2.5') }))).toEqual([]);
  });
  it('quantities', () => {
    expect([seconds('1s'), seconds('250ms'), seconds('2m'), seconds(5)]).toEqual([1, 0.25, 120, 5]);
    expect([cpu('500m'), cpu('2'), cpu(undefined)]).toEqual([0.5, 2, 0]);
    expect([bytes('192Mi'), bytes('1Gi'), bytes('1G')]).toEqual([192 * 2 ** 20, 2 ** 30, 1e9]);
  });
});
