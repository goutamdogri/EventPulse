// Role "late" (S4-F3): events.late records (Avro events.late-value, written by the processor's side output) ->
// late_events rows. Undecodable records are dead-lettered like the raw role's.

import { chDateTime64 } from '@eventpulse/clickhouse';
import { classifyParseCode } from '@eventpulse/retry';
import { AvroDecodeError, IncompatibleWriterError, NotAvroError, UnknownSchemaIdError } from '@eventpulse/schema';
import type { RecordSerde } from '@eventpulse/schema';
import type { RawMessage } from '@eventpulse/sink-common';
import type { RecordDecoder } from '../raw/writer.js';

/** The events.late-value record (schemas/events-late/v2.avsc; v1 records read possible_duplicate = false). */
export interface LateRecord {
  event_id: string;
  tenant_id: string;
  type: string;
  occurred_at: number;
  received_at: number;
  schema_version: number;
  payload_json: string;
  value: number;
  has_value: boolean;
  watermark_ms: number;
  lateness_ms: number;
  rejected_windows: string[];
  reason: string;
  possible_duplicate: boolean;
  processor_id: string;
  src_topic: string;
  src_partition: number;
  src_offset: number;
  emitted_at: number;
}

export interface LateRow {
  tenant_id: string;
  event_id: string;
  type: string;
  occurred_at: string;
  received_at: string;
  schema_version: number;
  value: number;
  has_value: 0 | 1;
  payload: string;
  watermark_at: string;
  lateness_ms: number;
  rejected_windows: string[];
  reason: string;
  possible_duplicate: 0 | 1;
  processor_id: string;
  src_topic: string;
  src_partition: number;
  src_offset: number;
  emitted_at: string;
}

export function toLateRow(r: LateRecord): LateRow {
  return {
    tenant_id: r.tenant_id,
    event_id: r.event_id.toLowerCase(),
    type: r.type,
    occurred_at: chDateTime64(Number(r.occurred_at)),
    received_at: chDateTime64(Number(r.received_at)),
    schema_version: r.schema_version,
    value: r.value,
    has_value: r.has_value ? 1 : 0,
    payload: r.payload_json,
    watermark_at: chDateTime64(Number(r.watermark_ms)),
    lateness_ms: Number(r.lateness_ms),
    rejected_windows: r.rejected_windows,
    reason: r.reason,
    possible_duplicate: r.possible_duplicate ? 1 : 0,
    processor_id: r.processor_id,
    src_topic: r.src_topic,
    src_partition: r.src_partition,
    src_offset: Number(r.src_offset),
    emitted_at: chDateTime64(Number(r.emitted_at)),
  };
}

export const avroErrorCode = (e: unknown): string =>
  e instanceof UnknownSchemaIdError ? 'unknown_schema_id' : e instanceof IncompatibleWriterError ? 'incompatible_schema' : e instanceof NotAvroError ? 'not_avro' : e instanceof AvroDecodeError ? 'avro_decode' : 'avro_decode';

export function lateDecoder(serde: Pick<RecordSerde<LateRecord>, 'prefetch' | 'decode'>): RecordDecoder<LateRow> {
  return {
    prefetch: (values) => serde.prefetch(values),
    decode(m: RawMessage) {
      if (!m.value || m.value.length === 0) return { ok: false, letter: { raw: m, errorClass: classifyParseCode('empty_value'), errorCode: 'empty_value', errorMessage: 'record has no value', attempts: 0 } };
      let rec: LateRecord;
      try {
        rec = serde.decode(m.value);
      } catch (e) {
        if (!(e instanceof UnknownSchemaIdError || e instanceof IncompatibleWriterError || e instanceof NotAvroError || e instanceof AvroDecodeError)) throw e; // not prefetched: a bug, never a dead letter
        const code = avroErrorCode(e);
        return { ok: false, letter: { raw: m, errorClass: classifyParseCode(code), errorCode: code, errorMessage: (e as Error).message, attempts: 0 } };
      }
      const row = toLateRow(rec);
      return { ok: true, row, raw: m, tenantId: rec.tenant_id, eventId: rec.event_id, receivedAt: new Date(Number(rec.emitted_at)).toISOString(), marker: rec.payload_json };
    },
  };
}
