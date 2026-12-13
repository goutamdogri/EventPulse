// What a rollout touches (Stage 7 step 9). Names are the rendered workloads (helmfile template, local), releases are
// helmfile's (deploy/helmfile.yaml.gotmpl), groups are the Kafka consumer groups (the ScaledObjects' consumerGroup).
export type Kind = 'deployment' | 'strimzipodset';
export interface Workload {
  ns: 'ep-app' | 'ep-data';
  kind: Kind;
  name: string;
  /** helmfile release that owns it (upgrade mode) */
  release?: string;
  /** Kafka consumer group whose lag must return to baseline */
  group?: string;
  /** pod selector (delete-pod mode); default app.kubernetes.io/name=<name> */
  selector?: string;
}

const app = (name: string, extra: Partial<Workload> = {}): Workload => ({ ns: 'ep-app', kind: 'deployment', name, release: name, ...extra });

export const APIS: Workload[] = [app('ingest-api'), app('query-api'), app('admin-api')];
/** the KEDA consumers: sink-clickhouse is one release with three Deployments */
export const CONSUMERS: Workload[] = [
  app('sink-clickhouse-raw', { release: 'sink-clickhouse', group: 'sink-clickhouse' }),
  app('sink-clickhouse-agg', { release: 'sink-clickhouse', group: 'sink-clickhouse-agg' }),
  app('sink-clickhouse-late', { release: 'sink-clickhouse', group: 'sink-clickhouse-late' }),
  app('processor', { group: 'processor' }),
  app('rule-engine', { group: 'rule-engine' }),
  app('notifier', { group: 'notifier' }),
];
export const DATA: Workload[] = [
  { ns: 'ep-data', kind: 'deployment', name: 'pgbouncer', release: 'ep-data' },
  // Strimzi rolls its brokers one at a time (manual rolling update annotation on the node pool's StrimziPodSet)
  { ns: 'ep-data', kind: 'strimzipodset', name: 'eventpulse-combined', selector: 'strimzi.io/pool-name=combined' },
];

export const COMPONENTS: Record<string, Workload[]> = {
  'ingest-api': [APIS[0]],
  apis: APIS,
  consumers: CONSUMERS,
  // every stateless workload at once, the edge included (Envoy rolls while it carries the load)
  all: [...APIS, ...CONSUMERS, app('outbox-relay'), app('envoy')],
  data: DATA,
};

/** every consumer group the pipeline has: lag is checked for all of them, whatever rolled */
export const ALL_GROUPS = CONSUMERS.map((w) => w.group!).filter(Boolean);

export function component(name: string): Workload[] {
  const c = COMPONENTS[name];
  if (c) return c;
  // a single Deployment by name, e.g. --component processor
  const one = [...APIS, ...CONSUMERS, ...DATA].find((w) => w.name === name);
  if (one) return [one];
  throw new Error(`unknown component ${name}: one of ${Object.keys(COMPONENTS).join(', ')} or a workload name`);
}

export const selectorOf = (w: Workload) => w.selector ?? `app.kubernetes.io/name=${w.name}`;
