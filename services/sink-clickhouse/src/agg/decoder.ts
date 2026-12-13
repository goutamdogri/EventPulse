// Role "agg" (S4-F6): aggregates.out records (Avro aggregates.out-value, written by the processor) -> one row of the
// Path B table of the record's window spec (agg_1m, agg_1h, agg_5m_s1m). Rows REPLACE (ReplacingMergeTree(version)),
// so the sink never adds anything up: duplicates, out-of-order versions and replays are absorbed by the table.
// A record whose window has no table here, or that is not Avro, is dead-lettered.

import { AGG_KIND_WATERMARK } from '@eventpulse/kafka-config';
import { assertIdentifier, chDateTime64 } from '@eventpulse/clickhouse';
import { classifyParseCode } from '@eventpulse/retry';
import { AvroDecodeError, IncompatibleWriterError, NotAvroError, UnknownSchemaIdError } from '@eventpulse/schema';
import type { RecordSerde } from '@eventpulse/schema';
import type { RawMessage } from '@eventpulse/sink-common';
import { avroErrorCode } from '../late/decoder.js';
import type { RecordDecoder } from '../raw/writer.js';

/** The aggregates.out-value record (schemas/aggregates/v1.avsc). */
export interface AggregateRecordV1 {
  tenant_id: string;
  type: string;
  window: string;
  window_start: number;
  window_end: number;
  src_partition: number;
  cnt: number;
  value_cnt: number;
  sum_value: number;
  min_value: number | null;
  max_value: number | null;
  max_received_at: number | null;
  contributions: number;
  version: number;
  is_final: boolean;
  kind: string;
  watermark_ms: number | null;
  emitted_at: number;
  processor_id: string;
}

export interface AggRow {
  tenant_id: string;
  type: string;
  /** DateTime('UTC'): whole seconds. */
  window_start: string;
  src_partition: number;
  cnt: number;
  value_cnt: number;
  sum_value: number;
  min_value: number | null;
  max_value: number | null;
  max_received_at: string;
  contributions: number;
  is_final: 0 | 1;
  kind: string;
  version: number;
  watermark_ms: number | null;
  processor_id: string;
  emitted_at: string;
}

/** Window spec -> Path B table (0004_path_b.sql). */
export const DEFAULT_AGG_TABLES: Readonly<Record<string, string>> = { '1m': 'agg_1m', '1h': 'agg_1h', '5m_s1m': 'agg_5m_s1m' };

/** AGG_TABLES "1m=agg_1m,1h=agg_1h": window -> table (identifiers checked). */
export function parseAggTables(s: string | undefined): Record<string, string> {
  if (!s) return { ...DEFAULT_AGG_TABLES };
  const out: Record<string, string> = {};
  for (const part of s.split(',').map((x) => x.trim()).filter(Boolean)) {
    const [w, t] = part.split('=').map((x) => x?.trim());
    if (!w || !t) throw new Error(`AGG_TABLES: "${part}" is not window=table`);
    out[w] = assertIdentifier(t);
  }
  if (Object.keys(out).length === 0) throw new Error('AGG_TABLES: empty');
  return out;
}

const dt = (ms: number) => chDateTime64(ms).slice(0, 19); // "YYYY-MM-DD hh:mm:ss"

export function toAggRow(r: AggregateRecordV1): AggRow {
  return {
    tenant_id: r.tenant_id,
    type: r.type,
    window_start: dt(Number(r.window_start)),
    src_partition: r.src_partition,
    cnt: Number(r.cnt),
    value_cnt: Number(r.value_cnt),
    sum_value: r.sum_value,
    min_value: r.min_value,
    max_value: r.max_value,
    max_received_at: chDateTime64(Number(r.max_received_at ?? 0)),
    contributions: Number(r.contributions),
    is_final: r.is_final ? 1 : 0,
    kind: r.kind,
    version: Number(r.version),
    watermark_ms: r.watermark_ms === null ? null : Number(r.watermark_ms),
    processor_id: r.processor_id,
    emitted_at: chDateTime64(Number(r.emitted_at)),
  };
}

const letter = (m: RawMessage, code: string, message: string, ids: { tenantId?: string } = {}) => ({
  ok: false as const,
  letter: { raw: m, errorClass: classifyParseCode(code), errorCode: code, errorMessage: message, attempts: 0, ...ids },
});

export function aggDecoder(serde: Pick<RecordSerde<AggregateRecordV1>, 'prefetch' | 'decode'>, tables: Readonly<Record<string, string>>): RecordDecoder<AggRow> {
  return {
    prefetch: (values) => serde.prefetch(values),
    decode(m: RawMessage) {
      if (!m.value || m.value.length === 0) return letter(m, 'empty_value', 'record has no value');
      let rec: AggregateRecordV1;
      try {
        rec = serde.decode(m.value);
      } catch (e) {
        if (!(e instanceof UnknownSchemaIdError || e instanceof IncompatibleWriterError || e instanceof NotAvroError || e instanceof AvroDecodeError)) throw e;
        return letter(m, avroErrorCode(e), (e as Error).message);
      }
      if (rec.kind === AGG_KIND_WATERMARK) return { ok: false, skip: true }; // the processor's punctuation: no row
      const table = tables[rec.window];
      if (!table) return letter(m, 'unknown_window', `window "${rec.window}" has no Path B table (AGG_TABLES: ${Object.keys(tables).join(', ')})`, { tenantId: rec.tenant_id });
      const row = toAggRow(rec);
      return {
        ok: true,
        row,
        table,
        raw: m,
        tenantId: rec.tenant_id,
        eventId: '',
        receivedAt: new Date(Number(rec.max_received_at ?? rec.emitted_at)).toISOString(),
        marker: `${rec.tenant_id}|${rec.type}|${rec.window}|${rec.window_start}|${rec.src_partition}@${rec.version}`,
      };
    },
  };
}
