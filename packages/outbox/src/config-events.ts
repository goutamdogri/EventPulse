// config.changed (S3-F4): the event services/admin-api puts in the outbox when a tenant's config changes.
// Avro, subject config.changed-value (schemas/config/v1.avsc), key = tenant id. FULL config snapshot, not a diff.

import { RecordSerde, SUBJECT_CONFIG_CHANGED, latestSchema } from '@eventpulse/schema';
import type { RegistryClient } from '@eventpulse/schema';

export const TOPIC_CONFIG_CHANGED = 'config.changed';
export const HEADER_EVENT_ID = 'event_id';
export const HEADER_VERSION = 'version';
export const HEADER_OUTBOX_ID = 'outbox_id';
/** Stage 5: the event's kind as a header, so a consumer can skip kinds it does not handle without decoding. */
export const HEADER_KIND = 'kind';
export const CONTENT_TYPE_CONFIG_AVRO = 'application/vnd.eventpulse.config-changed+avro';

/** What a config.changed event is about (v2 `kind`). Readers ignore kinds they do not know, but still apply the snapshot. */
export const CONFIG_KINDS = ['tenant_config', 'limits', 'rule', 'endpoint', 'api_key'] as const;
export type ConfigKind = (typeof CONFIG_KINDS)[number];

/**
 * Stage 6 (step 5b, S6-F5): events of the shard directory on the same topic, from the directory's own outbox.
 *   shard_map   a placement, override or shard changed; `version` = the new shard_map_epoch
 *   ring        a Redis ring membership changed; `version` = the shard_map_epoch, entity_id = the ring id,
 *               entity_version = the ring's membership epoch
 *   hot_list    (step 7a, S6-F7) the hot-tenant list (salted events.raw keys) changed; `version` = the
 *               shard_map_epoch, entity = { action, tenant_id, buckets, source }
 * tenant_id (and the Kafka key) is DIRECTORY_AGGREGATE, never a tenant: a consumer that applies snapshots by tenant
 * must skip these kinds (they carry an empty snapshot). `kind` is a string with a default in v2, so no new schema.
 */
export const DIRECTORY_KINDS = ['shard_map', 'ring', 'hot_list'] as const;
export type DirectoryKind = (typeof DIRECTORY_KINDS)[number];
export const DIRECTORY_AGGREGATE = '__directory__';
export const isDirectoryKind = (k: string | undefined | null): k is DirectoryKind => (DIRECTORY_KINDS as readonly string[]).includes(k ?? '');

/**
 * A config.changed event. `version` = tenants.config_version (Stage 5: every admin write of the tenant, any kind).
 * The Stage 5 fields are optional when WRITING (defaults: kind tenant_config, no entity, empty snapshot extras) and
 * always present after decoding: a v1 record decodes with the v2 defaults.
 */
export interface ConfigChanged {
  eventId: string;
  tenantId: string;
  version: number;
  changedAt: Date;
  /** tenant_config.config at this version ({} if none). */
  config: Record<string, unknown>;
  kind?: ConfigKind | DirectoryKind | string;
  /** rule_id / endpoint_id / API key hash; null for tenant_config and limits. */
  entityId?: string | null;
  entityVersion?: number;
  deleted?: boolean;
  /** The changed entity as the admin API returns it (never a secret); null for tenant_config and limits. */
  entity?: Record<string, unknown> | null;
  /** Effective limits at this version ({} in records written before Stage 5). */
  limits?: Record<string, unknown>;
  endpointIds?: string[];
}

export type DecodedConfigChanged = Required<ConfigChanged>;

interface ConfigChangedRecord {
  event_id: string;
  tenant_id: string;
  version: number;
  changed_at: number;
  config_json: string;
  kind: string;
  entity_id: string | null;
  entity_version: number;
  deleted: boolean;
  entity_json: string | null;
  limits_json: string;
  endpoint_ids: string[];
}

export const toConfigRecord = (e: ConfigChanged): ConfigChangedRecord => ({
  event_id: e.eventId.toLowerCase(),
  tenant_id: e.tenantId,
  version: e.version,
  changed_at: e.changedAt.getTime(),
  config_json: JSON.stringify(e.config),
  kind: e.kind ?? 'tenant_config',
  entity_id: e.entityId ?? null,
  entity_version: e.entityVersion ?? 0,
  deleted: e.deleted ?? false,
  entity_json: e.entity ? JSON.stringify(e.entity) : null,
  limits_json: JSON.stringify(e.limits ?? {}),
  endpoint_ids: e.endpointIds ?? [],
});

export const fromConfigRecord = (r: Partial<ConfigChangedRecord> & Pick<ConfigChangedRecord, 'event_id' | 'tenant_id' | 'version' | 'changed_at' | 'config_json'>): DecodedConfigChanged => ({
  eventId: r.event_id,
  tenantId: r.tenant_id,
  version: Number(r.version),
  changedAt: new Date(Number(r.changed_at)),
  config: JSON.parse(r.config_json),
  kind: r.kind ?? 'tenant_config',
  entityId: r.entity_id ?? null,
  entityVersion: Number(r.entity_version ?? 0),
  deleted: r.deleted ?? false,
  entity: r.entity_json ? JSON.parse(r.entity_json) : null,
  limits: JSON.parse(r.limits_json ?? '{}'),
  endpointIds: r.endpoint_ids ?? [],
});

/** Serde for config.changed-value with the newest local schema (producer: init() looks the id up, never registers). */
export class ConfigChangedSerde {
  readonly serde: RecordSerde<ConfigChangedRecord>;
  constructor(registry: RegistryClient | undefined, schemasDir?: string) {
    this.serde = new RecordSerde<ConfigChangedRecord>(registry, { subject: SUBJECT_CONFIG_CHANGED, schema: latestSchema(SUBJECT_CONFIG_CHANGED, schemasDir).parsed });
  }
  init() {
    return this.serde.init();
  }
  get ready() {
    return this.serde.ready;
  }
  encode(e: ConfigChanged): Buffer {
    return this.serde.encode(toConfigRecord(e));
  }
  async decode(b: Buffer): Promise<DecodedConfigChanged> {
    return fromConfigRecord(await this.serde.decodeAsync(b));
  }
}
