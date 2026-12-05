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

  private readonly oldTopics: string[] = [];

  private constructor(
    readonly rules: RulesLane,
    readonly sim: Sim,
    public topic: string,
    /** 9c: this lane's actions.retry.1..3 and actions.dlq */
    public retryTopics: string[],
    public dlqTopic: string,
  ) {}

  /**
   * New actions / retry / DLQ topics for the next test: every test starts new consumer groups FROM THE BEGINNING, so
   * shared topics would make it re-read every earlier test's records (a hung endpoint's backlog included).
   */
  async freshTopics(): Promise<void> {
    const id = randomUUID().slice(0, 8);
    this.oldTopics.push(this.topic, ...this.retryTopics, this.dlqTopic);
    this.topic = await createTopicNamed(`actions-notifier-${id}`, 3);
    const retry = [];
    for (let i = 1; i <= 3; i++) retry.push(await createTopicNamed(`actions-notifier-${id}-retry-${i}`, 3));
    this.retryTopics = retry;
    this.dlqTopic = await createTopicNamed(`actions-notifier-${id}-dlq`, 1);
  }

  /**
   * `o.sim`: options of the webhook-sim; `o.adminEnv`: admin-api env instead of the dev SSRF settings (security suite).
   */
  static async create(o: { sim?: Parameters<typeof startSim>[0]; adminEnv?: (sim: Sim) => Record<string, string>; defaultEndpointUrl?: (sim: Sim) => string } = {}): Promise<NotifierLane> {
    const sim = await startSim(o.sim);
    const rules = await RulesLane.create({ adminEnv: o.adminEnv?.(sim), defaultEndpointUrl: o.defaultEndpointUrl?.(sim) });
    const id = randomUUID().slice(0, 8);
    const topic = await createTopicNamed(`actions-notifier-${id}`, 3);
    const retryTopics = [];
    for (let i = 1; i <= 3; i++) retryTopics.push(await createTopicNamed(`actions-notifier-${id}-retry-${i}`, 3));
    const dlqTopic = await createTopicNamed(`actions-notifier-${id}-dlq`, 1);
    return new NotifierLane(rules, sim, topic, retryTopics, dlqTopic);
  }

  private readonly extraTenants: string[] = [];

  /** Another tenant of the lane (bulkhead tests), removed by cleanup. */
  async tenantNamed(name: string): Promise<string> {
    const t = await this.rules.lane.addTenant(`${name}_${randomUUID().slice(0, 6)}`);
    this.extraTenants.push(t);
    return t;
  }

  get tenant() {
    return this.rules.tenant;
  }

  /** S5-F9: the signing secret of each endpoint created here (returned once by admin-api). */
  readonly secrets = new Map<string, string>();

  /**
   * An endpoint of the lane's tenant (or `tenant`) at sim path `path`. S5-F9: the sim verifies that path's deliveries
   * with the secret admin-api returned.
   */
  async endpoint(path: string, over: Record<string, unknown> = {}, tenant = this.tenant): Promise<string> {
    const r = await this.rules.call('POST', '/endpoints', { url: this.sim.url(path), ...over }, tenant);
    if (r.status !== 201) throw new Error(`endpoint: ${r.status} ${JSON.stringify(r.body)}`);
    this.secrets.set(r.body.endpoint_id, r.body.secret);
    if (over.url === undefined) this.sim.setSecrets([r.body.secret], path);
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
      ACTION_RETRY_TOPICS: this.retryTopics.join(','),
      ACTION_RETRY_DELAYS_MS: '300,600,1200', // seconds to minutes in production; full jitter
      ACTION_DLQ_TOPIC: this.dlqTopic,
      NOTIFIER_RETRY_GROUP_PREFIX: `${group}-retry-`,
      NOTIFIER_INSTANCE: group,
      WEBHOOK_SECRET_KEY: this.rules.secretKey,
      ...RulesLane.DEV_SSRF,
      ...env,
    });
    this.procs.push(p);
    return p;
  }

  async log(keys?: string[]): Promise<Map<string, { status: string; attempts: number; last_status_code: number | null; last_error: string | null }>> {
    // by key when keys are given (any tenant of the lane), else the lane tenant's
    // S6-F5: by key the action may belong to a tenant on any shard: every shard is read
    const rows = keys
      ? (await Promise.all(this.rules.lane.tenants.allPools().map((p) => p.query('SELECT idempotency_key, status, attempts, last_status_code, last_error FROM action_log WHERE idempotency_key = ANY($1)', [keys])))).flatMap((r) => r.rows)
      : (await this.rules.lane.tenantPool.query('SELECT idempotency_key, status, attempts, last_status_code, last_error FROM action_log WHERE tenant_id = $1', [this.tenant])).rows;
    return new Map(rows.map((x) => [x.idempotency_key, x]));
  }

  /** Until every key has a final status (delivered / dlq). */
  async waitFinal(keys: string[], timeoutMs = 60_000) {
    const until = Date.now() + timeoutMs;
    for (;;) {
      const l = await this.log(keys);
      if (keys.every((k) => ['delivered', 'dlq'].includes(l.get(k)?.status ?? ''))) return l;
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
    for (const pool of this.rules.lane.tenants.allPools()) {
      // S6-F5: the tenants may sit on different shards
      await pool.query('DELETE FROM action_log WHERE tenant_id = $1 OR endpoint_id IN (SELECT endpoint_id FROM webhook_endpoints WHERE tenant_id = ANY($2))', [this.tenant, this.extraTenants]).catch(() => undefined);
      await pool.query('DELETE FROM endpoint_breaker_state WHERE tenant_id = ANY($1)', [this.extraTenants]).catch(() => undefined);
      await pool.query('DELETE FROM webhook_security_audit WHERE tenant_id = ANY($1)', [[this.tenant, ...this.extraTenants]]).catch(() => undefined);
    }
    await this.rules.lane.pool.query('DELETE FROM dlq_meta WHERE dlq_topic = ANY($1)', [[this.dlqTopic, ...this.oldTopics]]).catch(() => undefined);
    await this.rules.lane.tenantPool.query('DELETE FROM endpoint_breaker_state WHERE tenant_id = ANY($1)', [[this.tenant]]).catch(() => undefined);
    await this.sim.close();
    for (const t of [this.topic, ...this.retryTopics, this.dlqTopic, ...this.oldTopics]) await deleteTopic(t);
    await this.rules.cleanup();
  }
}

/** dead letters of this lane's DLQ */
export async function deadLetters(l: NotifierLane): Promise<{ error_class: string; error_code: string; attempts: number; source_topic: string; failed_topic: string; replayed_at: Date | null }[]> {
  const r = await l.rules.lane.pool.query('SELECT error_class, error_code, attempts, source_topic, failed_topic, replayed_at FROM dlq_meta WHERE dlq_topic = $1 ORDER BY id', [l.dlqTopic]);
  return r.rows;
}
