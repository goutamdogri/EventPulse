// Rule engine e2e harness (S5-F7, step 8b): a lane (admin-api + relay on a throw-away config.changed topic, its own
// tenant), one webhook endpoint, rules created through the admin API, a throw-away aggregates.out topic and a scripted
// stream on it, the rule-engine process, and the expected transitions computed with packages/rules (the golden).
import { randomBytes, randomUUID } from 'node:crypto';
import { EMPTY_TOTALS, run } from '@eventpulse/rules';
import type { EvalRule, RuleDefinition, WindowTotals } from '@eventpulse/rules';
import { createKafka, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, SUBJECT_AGGREGATES_OUT, latestSchema } from '@eventpulse/schema';
import { ADMIN_KEY, OutboxLane, spawnService, waitHttpReady } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { createTopicNamed, deleteTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';

export const MIN = 60_000;
/** Event time of window 0 (any epoch works: the engine runs on event time only). */
export const T0 = Date.UTC(2026, 11, 4, 9, 0);
export const PARTITIONS = 3;
export const PROBE = '__probe';

/** Per window: [src partition 0, src partition 1] counts of order.failed. Totals 120 140 60 90 40 120 140 160 20 120 10 10. */
export const FAILED = [[60, 60], [70, 70], [30, 30], [50, 40], [20, 20], [90, 30], [70, 70], [80, 80], [10, 10], [60, 60], [5, 5], [5, 5]];
/** heartbeat: windows 0..5 have 5 events, then nothing (the absence rule). */
export const HEARTBEAT = FAILED.map((_, i) => (i < 6 ? 5 : 0));
export const WINDOWS = FAILED.length;
export const LAST_END = T0 + WINDOWS * MIN;

export const THRESHOLD_RULE = (endpoint: string) => ({ name: 'orders failing', metric: 'count', event_type: 'order.failed', window: '1m', condition: { op: '>', value: 100, clear_value: 80 }, for_windows: 2, clear_windows: 1, cooldown_s: 0, action: { type: 'webhook', endpoint_id: endpoint }, severity: 'critical' });
export const ABSENCE_RULE = (endpoint: string) => ({ name: 'heartbeat missing', metric: 'count', event_type: 'heartbeat', window: '1m', condition: { op: 'absent' }, for_windows: 2, action: { type: 'webhook', endpoint_id: endpoint } });

export interface Agg {
  tenant_id: string; type: string; window: string; window_start: number; window_end: number; src_partition: number;
  cnt: number; value_cnt: number; sum_value: number; min_value: number | null; max_value: number | null; max_received_at: number | null;
  contributions: number; version: number; is_final: boolean; kind: string; watermark_ms: number | null; emitted_at: number; processor_id: string;
}

const agg = (tenant: string, type: string, i: number, src: number, cnt: number, kind: 'early' | 'final' | 'late_update', wm: number): Agg => {
  const start = T0 + i * MIN;
  const final = kind !== 'early';
  return { tenant_id: tenant, type, window: '1m', window_start: start, window_end: start + MIN, src_partition: src, cnt, value_cnt: cnt, sum_value: cnt, min_value: 1, max_value: 1, max_received_at: start + 1_000, contributions: cnt, version: 2 * cnt + (final ? 1 : 0) + (kind === 'late_update' ? 1_000 : 0), is_final: final, kind, watermark_ms: wm, emitted_at: Date.now(), processor_id: 'rules-e2e' };
};

export interface Placed {
  partition: number;
  record: Agg;
}

/**
 * The scripted stream: per window, early sub-aggregates (watermark = window start), then the finals (watermark = window
 * end), then one __probe final on EVERY partition (watermark = window end) so each partition's watermark moves even
 * where the tenant has nothing (that is what closes windows for the absence rule).
 */
export function script(tenant: string): Placed[] {
  const out: Placed[] = [];
  for (let i = 0; i < WINDOWS; i++) {
    const start = T0 + i * MIN;
    const end = start + MIN;
    FAILED[i].forEach((c, src) => out.push({ partition: src % PARTITIONS, record: agg(tenant, 'order.failed', i, src, Math.ceil(c / 2), 'early', start) }));
    FAILED[i].forEach((c, src) => out.push({ partition: src % PARTITIONS, record: agg(tenant, 'order.failed', i, src, c, 'final', end) }));
    if (HEARTBEAT[i] > 0) out.push({ partition: 2, record: agg(tenant, 'heartbeat', i, 0, HEARTBEAT[i], 'final', end) });
    for (let p = 0; p < PARTITIONS; p++) out.push({ partition: p, record: agg(PROBE, 'probe', i, p, 1, 'final', end) });
  }
  return out;
}

/** A late update of window 1 (after everything was evaluated) plus probes one window further. */
export function lateTail(tenant: string): Placed[] {
  const out: Placed[] = [{ partition: 0, record: agg(tenant, 'order.failed', 1, 0, 500, 'late_update', LAST_END) }];
  for (let p = 0; p < PARTITIONS; p++) out.push({ partition: p, record: agg(PROBE, 'probe', WINDOWS, p, 1, 'final', LAST_END + MIN) });
  return out;
}

export async function produce(topic: string, records: Placed[]): Promise<void> {
  const serde = new RecordSerde<Agg>(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL || 'http://localhost:8081', timeoutMs: 3_000 }), { subject: SUBJECT_AGGREGATES_OUT, schema: latestSchema(SUBJECT_AGGREGATES_OUT).parsed });
  await serde.init();
  const producer = createKafka({ ...loadKafkaClientConfig(process.env, 'rules-e2e'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 0 } as any);
  await producer.connect();
  try {
    for (const p of [0, 1, 2]) {
      const msgs = records.filter((r) => r.partition === p).map((r) => ({ partition: p, key: `${r.record.tenant_id}|${r.record.type}|${r.record.window}|${r.record.window_start}|${r.record.src_partition}`, value: serde.encode(r.record) }));
      if (msgs.length > 0) await producer.send({ topic, messages: msgs as any });
    }
  } finally {
    await producer.disconnect();
  }
}

export interface Row {
  rule_id: string;
  alert_id: string;
  seq: number;
  transition: string;
  window_start: number;
  reason: string | null;
}

/** What packages/rules says the engine must write for this script (window by window, empty windows included). */
export function golden(rules: { id: string; def: RuleDefinition }[]): Row[] {
  const out: Row[] = [];
  for (const r of rules) {
    const series = r.def.event_type === 'order.failed' ? FAILED.map((c) => c[0] + c[1]) : HEARTBEAT;
    const er: EvalRule = { rule_id: r.id, metric: r.def.metric, condition: r.def.condition, for_windows: r.def.for_windows, clear_windows: r.def.clear_windows, cooldown_s: r.def.cooldown_s };
    const ws = series.map((cnt, i) => ({ window_start: T0 + i * MIN, window_end: T0 + (i + 1) * MIN, totals: (cnt > 0 ? { cnt, value_cnt: cnt, sum_value: cnt, min_value: 1, max_value: 1 } : EMPTY_TOTALS) as WindowTotals }));
    for (const t of run(er, ws).transitions) out.push({ rule_id: t.rule_id, alert_id: t.alert_id, seq: t.seq, transition: t.transition, window_start: t.window_start, reason: null });
  }
  return sortRows(out);
}

export const sortRows = (rs: Row[]) => [...rs].sort((a, b) => a.rule_id.localeCompare(b.rule_id) || a.window_start - b.window_start || a.seq - b.seq);

export class RulesLane {
  private engines: NodeProcess[] = [];
  readonly rules: { id: string; def: RuleDefinition }[] = [];
  endpointId = '';

  private constructor(
    readonly lane: OutboxLane,
    readonly admin: NodeProcess,
    readonly topic: string,
    /** S5-F8: this lane's actions.pending (the lane's relay publishes it). */
    readonly actionsTopic: string,
    /** S5-F9: WEBHOOK_SECRET_KEY of this lane (admin-api encrypts the endpoint secrets with it, the notifier decrypts). */
    readonly secretKey: string,
  ) {}

  /**
   * S5-F9: the dev SSRF settings of the functional suites: http, any port, and the loopback range let through (the
   * webhook-sim runs on 127.0.0.1). The security suite (ssrf.e2e-spec) passes its own, without loopback.
   */
  static readonly DEV_SSRF = { WEBHOOK_ALLOW_HTTP: 'true', WEBHOOK_ALLOWED_PORTS: 'any', WEBHOOK_ALLOW_CIDRS: '127.0.0.0/8' };

  static async create(o: { adminEnv?: Record<string, string>; defaultEndpointUrl?: string } = {}): Promise<RulesLane> {
    const lane = await OutboxLane.create(3);
    const secretKey = randomBytes(32).toString('base64');
    const admin = lane.admin({ WEBHOOK_SECRET_KEY: secretKey, ...(o.adminEnv ?? RulesLane.DEV_SSRF) });
    const actionsTopic = await createTopicNamed(`actions-rules-${randomUUID()}`, 3);
    lane.relay({ RELAY_TOPICS: `${lane.topic},${actionsTopic}` });
    await waitHttpReady(admin);
    const topic = await createTopicNamed(`aggregates-rules-${randomUUID()}`, PARTITIONS);
    const l = new RulesLane(lane, admin, topic, actionsTopic, secretKey);
    const e = await l.call('POST', '/endpoints', { url: o.defaultEndpointUrl ?? 'http://127.0.0.1:9/hook' });
    if (e.status !== 201) throw new Error(`endpoint: ${e.status} ${JSON.stringify(e.body)}`);
    l.endpointId = e.body.endpoint_id;
    return l;
  }

  get tenant() {
    return this.lane.tenant;
  }

  async call(method: string, path: string, body?: unknown, tenant = this.tenant): Promise<{ status: number; body: any }> {
    const r = await fetch(this.admin.url(`/v1/admin/tenants/${tenant}${path}`), { method, headers: { authorization: `Bearer ${ADMIN_KEY}`, 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
    return { status: r.status, body: await r.json().catch(() => null) };
  }

  async addRule(body: Record<string, unknown>): Promise<string> {
    const r = await this.call('POST', '/rules', body);
    if (r.status !== 201) throw new Error(`rule: ${r.status} ${JSON.stringify(r.body)}`);
    this.rules.push({ id: r.body.rule_id, def: r.body.definition ?? r.body });
    return r.body.rule_id;
  }

  /** The rule-engine process on this lane's topics, tenant and lock. */
  engine(lockName: string, env: Record<string, string> = {}): NodeProcess {
    const p = spawnService('rule-engine', 'rule-engine', {
      DATABASE_URL: process.env.DATABASE_URL!,
      RULE_TOPIC: this.topic,
      RULE_ACTIONS_TOPIC: this.actionsTopic,
      RULE_GROUP_ID: `rules-e2e-${lockName}`,
      RULE_CONFIG_GROUP_ID: `rules-e2e-cfg-${lockName}`,
      RULE_LOCK_NAME: lockName,
      RULE_TENANTS: this.tenant,
      CONFIG_TOPIC: this.lane.topic,
      RULE_EVAL_GRACE_MS: '0',
      RULE_IDLE_PARTITION_MS: '3000',
      RULE_TICK_MS: '200',
      RULE_MAX_BATCH: '4',
      REDIS_URL: process.env.TEST_REDIS_URL ?? 'redis://localhost:6379/15',
      ...env,
    });
    this.engines.push(p);
    return p;
  }

  async transitions(): Promise<Row[]> {
    const r = await this.lane.pool.query('SELECT rule_id, alert_id, seq, transition, window_start, reason FROM alert_transitions WHERE tenant_id = $1', [this.tenant]);
    return sortRows(r.rows.map((x) => ({ rule_id: x.rule_id, alert_id: x.alert_id, seq: x.seq, transition: x.transition, window_start: new Date(x.window_start).getTime(), reason: x.reason })));
  }

  async states(): Promise<Record<string, string>> {
    const r = await this.lane.pool.query('SELECT rule_id, state FROM alerts WHERE tenant_id = $1', [this.tenant]);
    return Object.fromEntries(r.rows.map((x) => [x.rule_id, x.state]));
  }

  /** Forget everything the engine wrote for this lane (a fresh run on the same stream). */
  async resetEngineState(): Promise<void> {
    await this.lane.pool.query('DELETE FROM alert_transitions WHERE tenant_id = $1', [this.tenant]);
    await this.lane.pool.query('DELETE FROM alerts WHERE tenant_id = $1', [this.tenant]);
    await this.lane.pool.query('DELETE FROM actions WHERE tenant_id = $1', [this.tenant]);
    await this.lane.pool.query('DELETE FROM outbox WHERE topic = $1', [this.actionsTopic]);
    await this.lane.pool.query('DELETE FROM rule_engine_offsets WHERE topic = $1', [this.topic]);
  }

  /** S5-F8: the actions written for this lane's tenant, and the outbox rows of its actions topic. */
  async actions(): Promise<{ idempotency_key: string; kind: string; transition: string; status: string; rule_id: string; payload: any }[]> {
    const r = await this.lane.pool.query('SELECT idempotency_key, kind, transition, status, rule_id, payload FROM actions WHERE tenant_id = $1 ORDER BY idempotency_key', [this.tenant]);
    return r.rows;
  }

  async actionOutboxRows(): Promise<number> {
    const r = await this.lane.pool.query('SELECT count(*)::int AS n FROM outbox WHERE topic = $1', [this.actionsTopic]);
    return r.rows[0].n;
  }

  /** The actions every golden FIRING / RESOLVED must have produced: rule_id:alert_id:transition. */
  static actionKeys(rows: Row[]): string[] {
    return rows.filter((r) => r.transition === 'FIRING' || r.transition === 'RESOLVED').map((r) => `${r.rule_id}:${r.alert_id}:${r.transition}`).sort();
  }

  async resetOffsets(): Promise<void> {
    await this.lane.pool.query('DELETE FROM rule_engine_offsets WHERE topic = $1', [this.topic]);
  }

  /** Wait until the transitions equal `want` (and stay so for settleMs). */
  async waitTransitions(want: Row[], timeoutMs = 60_000, settleMs = 1_500): Promise<Row[]> {
    const key = (rs: Row[]) => JSON.stringify(rs.map(({ reason: _r, ...x }) => x));
    const until = Date.now() + timeoutMs;
    let got: Row[] = [];
    while (Date.now() < until) {
      got = await this.transitions();
      if (key(got) === key(want)) {
        await sleep(settleMs);
        got = await this.transitions();
        if (key(got) === key(want)) return got;
      }
      await sleep(200);
    }
    return got;
  }

  async stopEngines() {
    await Promise.all(this.engines.map((e) => e.stop()));
    this.engines = [];
  }

  async cleanup() {
    await Promise.all(this.engines.map((e) => e.kill()));
    await this.resetEngineState().catch(() => undefined);
    await this.lane.cleanup();
    await deleteTopic(this.topic);
    await deleteTopic(this.actionsTopic);
  }
}

/** One labelled series of a metric (e.g. ep_rule_suppressed_total{reason="duplicate"}); 0 if absent. */
export async function metricSeries(engine: NodeProcess, name: string, labels: string): Promise<number> {
  const text = await (await fetch(engine.url('/metrics'))).text();
  const line = text.split('\n').find((l) => l.startsWith(`${name}{${labels}} `));
  return line ? Number(line.split(' ').at(-1)) : 0;
}

export async function stats(engine: NodeProcess): Promise<any> {
  return engine.json('/debug/stats');
}
