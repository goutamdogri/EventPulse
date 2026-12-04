// Notifier e2e harness (S5-F8, step 9b): a RulesLane (admin-api, relay, tenant), endpoints pointing at an in-process
// webhook-sim, actions produced straight onto a throw-away actions topic (Avro actions.pending-value, key = endpoint),
// and the notifier process.
import { randomUUID } from 'node:crypto';
import { createKafka, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, SUBJECT_ACTIONS_PENDING, latestSchema } from '@eventpulse/schema';
import { startSim } from '@eventpulse/webhook-sim';
import type { Sim } from '@eventpulse/webhook-sim';
import { spawnService } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { createTopicNamed, deleteTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { RulesLane } from './harness.js';

export interface ActionMsg {
  action_id: string; idempotency_key: string; kind: string; tenant_id: string; rule_id: string; rule_version: number; alert_id: string;
  transition: string; seq: number; severity: string; endpoint_id: string; window: { start: number; end: number };
  value: number | null; threshold: number | null; reason: string | null; suppressed: number; created_at: number;
}

const ULID = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
const fakeUlid = () => Array.from({ length: 26 }, () => ULID[Math.floor(Math.random() * 32)]).join('');

export class NotifierLane {
  private procs: NodeProcess[] = [];

  private constructor(
    readonly rules: RulesLane,
    readonly sim: Sim,
    readonly topic: string,
  ) {}

  static async create(): Promise<NotifierLane> {
    const rules = await RulesLane.create();
    const sim = await startSim();
    const topic = await createTopicNamed(`actions-notifier-${randomUUID()}`, 3);
    return new NotifierLane(rules, sim, topic);
  }

  get tenant() {
    return this.rules.tenant;
  }

  /** An endpoint of the lane's tenant at sim path `path`. */
  async endpoint(path: string, over: Record<string, unknown> = {}): Promise<string> {
    const r = await this.rules.call('POST', '/endpoints', { url: this.sim.url(path), ...over });
    if (r.status !== 201) throw new Error(`endpoint: ${r.status} ${JSON.stringify(r.body)}`);
    return r.body.endpoint_id;
  }

  action(endpointId: string, over: Partial<ActionMsg> = {}): ActionMsg {
    const id = fakeUlid();
    return { action_id: `a_${id}`, idempotency_key: `r_x:r_x:${id}:FIRING`, kind: 'alert', tenant_id: this.tenant, rule_id: 'r_x', rule_version: 1, alert_id: `r_x:${id}`, transition: 'FIRING', seq: 2, severity: 'critical', endpoint_id: endpointId, window: { start: Date.now() - 60_000, end: Date.now() }, value: 150, threshold: 100, reason: null, suppressed: 0, created_at: Date.now(), ...over };
  }

  async produce(actions: ActionMsg[]): Promise<void> {
    const serde = new RecordSerde<ActionMsg>(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL || 'http://localhost:8081', timeoutMs: 3_000 }), { subject: SUBJECT_ACTIONS_PENDING, schema: latestSchema(SUBJECT_ACTIONS_PENDING).parsed });
    await serde.init();
    const producer = createKafka({ ...loadKafkaClientConfig(process.env, 'notifier-e2e'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 0 } as any);
    await producer.connect();
    try {
      await producer.send({ topic: this.topic, messages: actions.map((a) => ({ key: a.endpoint_id, value: serde.encode(a) })) as any });
    } finally {
      await producer.disconnect();
    }
  }

  notifier(group: string, env: Record<string, string> = {}): NodeProcess {
    const p = spawnService('notifier', 'notifier', {
      DATABASE_URL: process.env.DATABASE_URL!,
      ACTIONS_TOPIC: this.topic,
      NOTIFIER_GROUP_ID: group,
      CONFIG_TOPIC: this.rules.lane.topic,
      NOTIFIER_RETRY_BACKOFF_MS: '50',
      NOTIFIER_INPROCESS_RETRIES: '3',
      ...env,
    });
    this.procs.push(p);
    return p;
  }

  async log(keys?: string[]): Promise<Map<string, { status: string; attempts: number; last_status_code: number | null; last_error: string | null }>> {
    const r = await this.rules.lane.pool.query('SELECT idempotency_key, status, attempts, last_status_code, last_error FROM action_log WHERE tenant_id = $1 AND ($2::text[] IS NULL OR idempotency_key = ANY($2))', [this.tenant, keys ?? null]);
    return new Map(r.rows.map((x) => [x.idempotency_key, x]));
  }

  /** Until every key has a final status (delivered / failed / dlq). */
  async waitFinal(keys: string[], timeoutMs = 60_000) {
    const until = Date.now() + timeoutMs;
    for (;;) {
      const l = await this.log(keys);
      if (keys.every((k) => ['delivered', 'failed', 'dlq'].includes(l.get(k)?.status ?? ''))) return l;
      if (Date.now() > until) throw new Error(`not final after ${timeoutMs} ms: ${JSON.stringify(Object.fromEntries(l))}`);
      await sleep(200);
    }
  }

  async stop() {
    await Promise.all(this.procs.map((p) => p.stop()));
    this.procs = [];
  }

  async cleanup() {
    await Promise.all(this.procs.map((p) => p.kill()));
    await this.rules.lane.pool.query('DELETE FROM action_log WHERE tenant_id = $1', [this.tenant]).catch(() => undefined);
    await this.sim.close();
    await deleteTopic(this.topic);
    await this.rules.cleanup();
  }
}
