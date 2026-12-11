// Key revocation closes live connections (plan step 1.6). A ticket is checked once, at the handshake, so without this
// a connection opened with a key would outlive the key's revocation by up to GW_MAX_SESSION_AGE_MS.
//
// This node consumes config.changed with a group of its own (`realtime-gateway.<instance>.<pid>`: every node must see
// every event), from latest, committing nothing. admin-api's DELETE /v1/api-keys/:id emits
// { kind: "api_key", entity_id: <sha256 hex of the key>, deleted: true }; each session stores the first 16 hex chars
// of its key's hash (the ticket's kh), so the match is a prefix match. The `kind` header lets every other event (the
// bulk of the topic) be skipped without decoding.
//
// Deliberately not packages/config-invalidator: that brings Postgres, the caches and the shard router into a process
// that needs none of them. Stage 6 has no "tenant disabled" event; when one exists it is handled here the same way
// (close the tenant's sessions with 4010).

import { hostname } from 'node:os';
import { createKafka } from '@eventpulse/kafka-config';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, SUBJECT_CONFIG_CHANGED, latestSchema } from '@eventpulse/schema';

export interface Revocation {
  /** Full sha256 hex of the revoked key. */
  keyHash: string;
  tenant: string;
}

interface ConfigChangedFields {
  tenant_id: string;
  kind: string;
  entity_id: string | null;
  deleted: boolean;
}

export const revocationGroup = (instance: string, host = hostname(), pid = process.pid) => `realtime-gateway.${instance}.${host}.${pid}`;

/** The revocation in one config.changed message, if any. Pure: unit-tested without Kafka. */
export async function revocationOf(headers: Record<string, unknown> | undefined, value: Buffer | null, decode: (b: Buffer) => Promise<ConfigChangedFields>): Promise<Revocation | null> {
  const kindHeader = headers?.kind;
  const kind = kindHeader === undefined ? undefined : String(Array.isArray(kindHeader) ? kindHeader[0] : kindHeader);
  // Records written before Stage 5 have no header: decode those.
  if (kind !== undefined && kind !== 'api_key') return null;
  if (!value) return null;
  const e = await decode(value);
  if (e.kind !== 'api_key' || !e.deleted || !e.entity_id || !/^[0-9a-f]{64}$/i.test(e.entity_id)) return null;
  return { keyHash: e.entity_id.toLowerCase(), tenant: e.tenant_id };
}

export interface RevocationListenerOptions {
  instance: string;
  topic: string;
  kafka: KafkaClientConfig;
  registry: { url: string; timeoutMs: number };
  onRevoke: (r: Revocation) => void;
  log: { info(m: string, f?: Record<string, unknown>): void; warn(m: string, f?: Record<string, unknown>): void };
}

export class RevocationListener {
  readonly groupId: string;
  private consumer?: ReturnType<ReturnType<typeof createKafka>['consumer']>;
  private readonly serde: RecordSerde<ConfigChangedFields>;
  private assigned = false;

  constructor(private readonly o: RevocationListenerOptions) {
    this.groupId = revocationGroup(o.instance);
    this.serde = new RecordSerde<ConfigChangedFields>(new RegistryClient({ url: o.registry.url, timeoutMs: o.registry.timeoutMs }), {
      subject: SUBJECT_CONFIG_CHANGED,
      schema: latestSchema(SUBJECT_CONFIG_CHANGED).parsed,
    });
  }

  /** Ready once the group has its partitions: a revocation produced before that could be missed. */
  get ready(): boolean {
    return this.assigned;
  }

  async start(): Promise<void> {
    const kafka = createKafka(this.o.kafka);
    this.consumer = kafka.consumer({
      kafkaJS: { groupId: this.groupId, fromBeginning: false, autoCommit: false, allowAutoTopicCreation: false },
      rebalance_cb: (err: { code: number }, assignment: unknown[]) => {
        // -175 = ERR__ASSIGN_PARTITIONS
        this.assigned = err.code === -175 ? assignment.length > 0 : false;
      },
    } as any);
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.o.topic] });
    await this.consumer.run({
      eachMessage: async ({ message }) => {
        try {
          const r = await revocationOf(message.headers as Record<string, unknown> | undefined, message.value ?? null, (b) => this.serde.decodeAsync(b));
          if (r) this.o.onRevoke(r);
        } catch (e) {
          // A bad record never stops the consumer; it is logged without its contents.
          this.o.log.warn('config.changed record skipped', { offset: message.offset, error: (e as Error).name });
        }
      },
    });
    this.o.log.info('revocation listener started', { group: this.groupId, topic: this.o.topic });
  }

  async stop(): Promise<void> {
    await this.consumer?.disconnect().catch(() => undefined);
  }
}
