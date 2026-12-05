// The message contract on events.raw, shared by the producer (ingest-api) and the consumers.
//
//   key     tenant_id (default) or event_id      KAFKA_KEY_MODE=tenant|event
//           `${tenant_id}:${bucket}` for a salted (hot) tenant with KAFKA_KEY_MODE=tenant (Stage 6, step 7a, S6-F7):
//           bucket = murmur3(lowercase event_id) mod K, headers ep-salt = K, ep-bucket = bucket. The same event_id
//           always gets the same bucket (as long as K does not change), so a retry lands on the same partition.
//           KAFKA_KEY_MODE=event already spreads every tenant: salting does not apply there.
//           NEVER parse the tenant from the key: it is the envelope's tenant_id.
//   value   JSON: { event_id, tenant_id, type, occurred_at, schema_version, payload }          (Stage 2, legacy)
//           or Avro in the Confluent wire format (Stage 3, S3-F7: packages/schema), via `serialize`
//   headers received_at (ISO, API receipt time), schema_version, request_id, content-type (Stage 3)
//
// Decoding (and the poison handling that goes with it) lives in the consumer, not here.

import { murmur3 } from '@eventpulse/hashring';
import { HEADER_BUCKET, HEADER_SALT } from './topics.js';

export const KEY_MODES = ['tenant', 'event'] as const;
export type KeyMode = (typeof KEY_MODES)[number];

export const HEADER_RECEIVED_AT = 'received_at';
export const HEADER_SCHEMA_VERSION = 'schema_version';
export const HEADER_REQUEST_ID = 'request_id';
export const HEADER_CONTENT_TYPE = 'content-type';
export const CONTENT_TYPE_JSON = 'application/vnd.eventpulse.event+json';

export interface EventEnvelope {
  event_id: string;
  tenant_id: string;
  type: string;
  occurred_at: string;
  schema_version: number;
  payload: Record<string, unknown>;
}

export interface EncodedEvent {
  key: string;
  value: Buffer;
  headers: Record<string, string>;
  /** Approximate size on the wire before compression: key + value + header keys/values. */
  sizeBytes: number;
}

export interface EncodeInput {
  tenantId: string;
  event: Omit<EventEnvelope, 'tenant_id'>;
  receivedAt: Date;
  requestId: string;
  keyMode: KeyMode;
  /**
   * S6-F7 (step 7a): salt the key over K buckets (the tenant is in the hot list). Only with keyMode tenant; 0 or
   * absent = not salted. K = 1 keeps the unsalted key (and sets the headers).
   */
  saltBuckets?: number;
  /** Stage 3: encode the value another way (Avro). Default: the Stage 2 JSON value. */
  serialize?: (envelope: EventEnvelope, receivedAt: Date) => { value: Buffer; contentType: string };
}

export function encodeEvent(i: EncodeInput): EncodedEvent {
  const envelope: EventEnvelope = {
    event_id: i.event.event_id,
    tenant_id: i.tenantId, // always from the API key, never from the body
    type: i.event.type,
    occurred_at: i.event.occurred_at,
    schema_version: i.event.schema_version,
    payload: i.event.payload,
  };
  const salted = i.keyMode === 'tenant' && (i.saltBuckets ?? 0) > 0;
  const bucket = salted ? saltBucket(i.event.event_id, i.saltBuckets!) : 0;
  const key = i.keyMode === 'tenant' ? saltedKey(i.tenantId, salted ? i.saltBuckets! : 0, bucket) : i.event.event_id;
  const s = i.serialize ? i.serialize(envelope, i.receivedAt) : { value: Buffer.from(JSON.stringify(envelope)), contentType: CONTENT_TYPE_JSON };
  const value = s.value;
  const headers = {
    [HEADER_RECEIVED_AT]: i.receivedAt.toISOString(),
    [HEADER_SCHEMA_VERSION]: String(i.event.schema_version),
    [HEADER_REQUEST_ID]: i.requestId,
    [HEADER_CONTENT_TYPE]: s.contentType,
    ...(salted ? { [HEADER_SALT]: String(i.saltBuckets), [HEADER_BUCKET]: String(bucket) } : {}),
  };
  let sizeBytes = Buffer.byteLength(key) + value.length;
  for (const [k, v] of Object.entries(headers)) sizeBytes += Buffer.byteLength(k) + Buffer.byteLength(v);
  return { key, value, headers, sizeBytes };
}

/**
 * S6-F7: the bucket of an event for a tenant salted over K buckets: murmur3 (packages/hashring, the ring's hash) of
 * the lower-cased event_id, mod K. Stable: the same event_id, whatever its case, always gets the same bucket.
 */
export function saltBucket(eventId: string, buckets: number): number {
  if (!Number.isInteger(buckets) || buckets < 1) throw new RangeError(`buckets must be a positive integer, got ${buckets}`);
  return buckets === 1 ? 0 : murmur3(eventId.toLowerCase()) % buckets;
}

/** The events.raw key of a tenant: the tenant itself when unsalted or K = 1, else `${tenant}:${bucket}`. */
export function saltedKey(tenantId: string, buckets: number, bucket: number): string {
  return buckets > 1 ? `${tenantId}:${bucket}` : tenantId;
}
