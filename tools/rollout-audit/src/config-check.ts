// Stage 7 step 9.2: "zero downtime needs several cooperating settings". Each rule below is one of them; a change
// that breaks one fails `make rollout-config-check` (and k8s-validate) before any rollout under load does.
// Input: the rendered manifests of an environment (helmfile template). Pure.
//
//   R1 strategy       every app Deployment: RollingUpdate, maxUnavailable 0, maxSurge >= 1 (a pod is never removed
//                     before its replacement is ready)
//   R2 propagation    an API behind Envoy: preStop sleep >= the time Envoy can still send it requests after the
//                     endpoint removal = the DNS TTL (Envoy respects it; CoreDNS's kubernetes plugin: 5 s) or
//                     Envoy's refresh rate when it does not + 1 s endpoint propagation + 1 s margin
//   R3 grace          terminationGracePeriodSeconds > preStop + SHUTDOWN_DEADLINE_MS (else SIGKILL while draining);
//                     Envoy: > preStop + --drain-time-s
//   R4 readiness      every app Deployment has a readiness probe (new pods take traffic only when ready: producer
//                     connected, consumer joined)
//   R5 pdb            every multi-replica app Deployment has a PDB with maxUnavailable 1
//   R6 keep-alive     Envoy's upstream idle_timeout < Node's keepAliveTimeout (65 s): Envoy closes first, never
//                     reuses a connection the app just closed
//   R7 retries        ingest's route retries only before the request reached the app (connect-failure,
//                     reset-before-request): a draining pod refusing a connection is retried, a POST the app may
//                     have processed is not
//   R8 capacity       the namespace quota holds every app Deployment at its minimum plus one surge pod each (a
//                     rollout of `all` at once)
import { parse } from 'yaml';

export interface Finding {
  rule: string;
  subject: string;
  ok: boolean;
  detail: string;
}
export interface Options {
  /** CoreDNS answer TTL for headless Services (kubernetes plugin default 5) */
  dnsTtlS: number;
  /** Node http.Server keepAliveTimeout of every service (packages/lifecycle/src/http.ts) */
  nodeKeepAliveS: number;
  /** the Deployments that get traffic from Envoy */
  edgeApis: string[];
}
export const DEFAULT_OPTIONS: Options = { dnsTtlS: 5, nodeKeepAliveS: 65, edgeApis: ['ingest-api', 'query-api', 'admin-api'] };

type Obj = any;

/** Kubernetes duration / quantity helpers */
export const seconds = (d: string | number | undefined): number | null => {
  if (d === undefined || d === null) return null;
  if (typeof d === 'number') return d;
  const m = /^([\d.]+)(ms|s|m|h)?$/.exec(d.trim());
  if (!m) return null;
  const v = Number(m[1]);
  return m[2] === 'ms' ? v / 1000 : m[2] === 'm' ? v * 60 : m[2] === 'h' ? v * 3600 : v;
};
export const cpu = (q: string | number | undefined): number => {
  if (q === undefined) return 0;
  const s = String(q);
  return s.endsWith('m') ? Number(s.slice(0, -1)) / 1000 : Number(s);
};
const UNITS: Record<string, number> = { Ki: 2 ** 10, Mi: 2 ** 20, Gi: 2 ** 30, Ti: 2 ** 40, K: 1e3, M: 1e6, G: 1e9, T: 1e12 };
export const bytes = (q: string | number | undefined): number => {
  if (q === undefined) return 0;
  const m = /^([\d.]+)([KMGT]i?)?$/.exec(String(q));
  if (!m) return 0;
  return Number(m[1]) * (m[2] ? UNITS[m[2]] : 1);
};

const isApp = (d: Obj) => d.kind === 'Deployment' && d.metadata?.labels?.['app.kubernetes.io/part-of'] === 'eventpulse' && d.metadata?.labels?.['app.kubernetes.io/component'] !== 'data';
const container = (d: Obj) => d.spec.template.spec.containers[0];
const preStopOf = (d: Obj): number => {
  const ls = container(d).lifecycle?.preStop;
  return ls?.sleep?.seconds ?? 0;
};
const envOf = (d: Obj, name: string): string | undefined => container(d).env?.find((e: Obj) => e.name === name)?.value;

/** Envoy's config, parsed out of its ConfigMap. */
function envoyConfig(docs: Obj[]): Obj | null {
  const cm = docs.find((d) => d.kind === 'ConfigMap' && d.metadata?.name === 'envoy' && d.data?.['envoy.yaml']);
  return cm ? parse(cm.data['envoy.yaml']) : null;
}
function walk(o: Obj, f: (k: string, v: Obj, parent: Obj) => void): void {
  if (!o || typeof o !== 'object') return;
  for (const [k, v] of Object.entries(o)) {
    f(k, v, o);
    walk(v, f);
  }
}

export function check(docs: Obj[], o: Options = DEFAULT_OPTIONS): Finding[] {
  const out: Finding[] = [];
  const add = (rule: string, subject: string, ok: boolean, detail: string) => out.push({ rule, subject, ok, detail });
  const apps = docs.filter(isApp);
  const envoy = envoyConfig(docs);
  const clusters: Obj[] = envoy?.static_resources?.clusters ?? [];

  for (const d of apps) {
    const name = d.metadata.name;
    const st = d.spec.strategy ?? {};
    const ru = st.rollingUpdate ?? {};
    const surge = Number(ru.maxSurge ?? 0);
    const unavailable = String(ru.maxUnavailable ?? '25%');
    add('R1 strategy', name, (st.type ?? 'RollingUpdate') === 'RollingUpdate' && unavailable === '0' && surge >= 1, `maxSurge ${ru.maxSurge ?? 'default'}, maxUnavailable ${ru.maxUnavailable ?? 'default (25%)'}`);

    const grace = d.spec.template.spec.terminationGracePeriodSeconds ?? 30;
    const pre = preStopOf(d);
    if (name === 'envoy') {
      const args: string[] = container(d).args ?? [];
      const i = args.indexOf('--drain-time-s');
      const drain = i >= 0 ? Number(args[i + 1]) : 600;
      add('R3 grace', name, grace > pre + drain, `terminationGracePeriodSeconds ${grace} vs preStop ${pre} + drain ${drain}`);
    } else {
      const deadline = Math.ceil(Number(envOf(d, 'SHUTDOWN_DEADLINE_MS') ?? 25_000) / 1000);
      add('R3 grace', name, grace > pre + deadline, `terminationGracePeriodSeconds ${grace} vs preStop ${pre} + shutdown deadline ${deadline}`);
    }
    add('R4 readiness', name, !!container(d).readinessProbe, container(d).readinessProbe ? `${container(d).readinessProbe.httpGet?.path ?? 'probe'} every ${container(d).readinessProbe.periodSeconds ?? 10} s` : 'no readiness probe: new pods take traffic before they can serve');

    const min = minReplicas(docs, d);
    if (min > 1 || name === 'envoy') {
      const pdb = docs.find((p) => p.kind === 'PodDisruptionBudget' && p.spec?.selector?.matchLabels?.['app.kubernetes.io/name'] === name);
      add('R5 pdb', name, !!pdb && String(pdb.spec.maxUnavailable) === '1', pdb ? `maxUnavailable ${pdb.spec.maxUnavailable ?? '-'}, minAvailable ${pdb.spec.minAvailable ?? '-'}` : 'no PodDisruptionBudget');
    }
  }

  // R2: per API behind Envoy, from the cluster that resolves its headless Service
  for (const api of o.edgeApis) {
    const d = apps.find((x) => x.metadata.name === api);
    if (!d) continue;
    const c = clusters.find((cl) => JSON.stringify(cl.load_assignment ?? {}).includes(`"${api}-headless"`));
    if (!c) {
      add('R2 propagation', api, false, `no Envoy cluster resolves ${api}-headless`);
      continue;
    }
    const dns = c.cluster_type?.typed_config ?? c;
    const refresh = dns.respect_dns_ttl ? o.dnsTtlS : (seconds(dns.dns_refresh_rate) ?? 5);
    const bound = refresh + 1 + 1;
    const pre = preStopOf(d);
    add('R2 propagation', api, pre >= bound, `preStop ${pre} s vs ${bound} s (${dns.respect_dns_ttl ? `DNS TTL ${o.dnsTtlS}` : `refresh ${refresh}`} s + 1 s propagation + 1 s margin)`);
  }

  // R6: every upstream idle timeout of an app cluster below Node's keep-alive
  if (envoy) {
    for (const c of clusters) {
      if (!o.edgeApis.some((a) => JSON.stringify(c.load_assignment ?? {}).includes(`"${a}-headless"`))) continue;
      let idle: number | null = null;
      walk(c.typed_extension_protocol_options, (k, v) => {
        if (k === 'idle_timeout') idle = seconds(v);
      });
      add('R6 keep-alive', `envoy cluster ${c.name}`, idle !== null && idle < o.nodeKeepAliveS, `upstream idle_timeout ${idle ?? 'unset (1 h default)'} s vs Node keepAliveTimeout ${o.nodeKeepAliveS} s`);
    }
    // R7: the ingest routes
    const ingest = clusters.find((c) => JSON.stringify(c.load_assignment ?? {}).includes('"ingest-api-headless"'));
    const policies: string[] = [];
    walk(envoy, (k, v, parent) => {
      if (k === 'route' && v?.cluster === ingest?.name && v?.retry_policy) policies.push(String(v.retry_policy.retry_on ?? ''));
      void parent;
    });
    for (const p of policies.length ? policies : ['']) {
      const on = p.split(',').map((x) => x.trim()).filter(Boolean);
      const unsafe = on.filter((x) => !['connect-failure', 'refused-stream', 'reset-before-request'].includes(x));
      add('R7 retries', 'envoy route -> ingest', on.includes('connect-failure') && on.includes('reset-before-request') && unsafe.length === 0, p ? `retry_on ${p}${unsafe.length ? ` (unsafe for a POST: ${unsafe.join(', ')})` : ''}` : 'no retry policy on the ingest route: a draining pod refusing a connection fails the request');
    }
  } else add('R6 keep-alive', 'envoy', false, 'no envoy ConfigMap in the manifests');

  // R8: the app namespace's quota vs every app Deployment at its minimum + one surge pod each
  const quota = docs.find((q) => q.kind === 'ResourceQuota' && q.metadata?.namespace === 'ep-app') ?? docs.find((q) => q.kind === 'ResourceQuota' && q.metadata?.name === 'budget');
  if (quota) {
    let needCpu = 0;
    let needMem = 0;
    for (const d of apps) {
      const per = podRequests(d);
      const n = minReplicas(docs, d) + 1;
      needCpu += per.cpu * n;
      needMem += per.mem * n;
    }
    const hardCpu = cpu(quota.spec.hard['requests.cpu']);
    const hardMem = bytes(quota.spec.hard['requests.memory']);
    add('R8 capacity', 'ep-app quota', needCpu <= hardCpu && needMem <= hardMem, `minimum + one surge pod each: ${needCpu.toFixed(2)} of ${hardCpu} CPU, ${(needMem / 2 ** 30).toFixed(2)} of ${(hardMem / 2 ** 30).toFixed(2)} GiB requested`);
  }
  return out;
}

function podRequests(d: Obj): { cpu: number; mem: number } {
  let c = 0;
  let m = 0;
  for (const k of d.spec.template.spec.containers ?? []) {
    c += cpu(k.resources?.requests?.cpu);
    m += bytes(k.resources?.requests?.memory);
  }
  return { cpu: c, mem: m };
}

/** the replicas a Deployment runs at least: its HPA's or ScaledObject's minimum, else spec.replicas */
export function minReplicas(docs: Obj[], d: Obj): number {
  const name = d.metadata.name;
  const hpa = docs.find((h) => h.kind === 'HorizontalPodAutoscaler' && h.spec?.scaleTargetRef?.name === name);
  if (hpa) return hpa.spec.minReplicas ?? 1;
  const so = docs.find((s) => s.kind === 'ScaledObject' && s.spec?.scaleTargetRef?.name === name);
  if (so) return so.spec.minReplicaCount ?? 0;
  return d.spec.replicas ?? 1;
}
