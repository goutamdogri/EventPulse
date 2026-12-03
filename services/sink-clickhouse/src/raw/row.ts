// One parsed events.raw record -> one events_raw row (S4-F1). Pure.
//
// Times go in as 'YYYY-MM-DD hh:mm:ss.sss' UTC: an occurred_at sent with an offset (+05:30) is converted, never
// stored as local time. value / has_value come from packages/windowing extractValue, the same function the
// processor uses, so the SQL reference over events_raw and Path B agree on which events carry a value.

import { chDateTime64 } from '@eventpulse/clickhouse';
import type { EventRow } from '@eventpulse/sink-common';
import { extractValue } from '@eventpulse/windowing';

export interface RawRow {
  tenant_id: string;
  event_id: string;
  type: string;
  occurred_at: string;
  received_at: string;
  schema_version: number;
  value: number;
  has_value: 0 | 1;
  source: string | null;
  payload: string;
  kafka_partition: number;
  kafka_offset: string;
}

export function toRawRow(r: EventRow, valuePath: readonly string[]): RawRow {
  const payloadObj = r.payload_obj ?? (JSON.parse(r.payload) as Record<string, unknown>);
  const v = extractValue(payloadObj, valuePath);
  return {
    tenant_id: r.tenant_id,
    event_id: r.event_id.toLowerCase(),
    type: r.type,
    occurred_at: chDateTime64(r.occurred_at),
    received_at: chDateTime64(r.received_at),
    schema_version: r.schema_version,
    value: v.value,
    has_value: v.hasValue ? 1 : 0,
    source: r.source ?? null,
    payload: r.payload,
    kafka_partition: r.partition,
    kafka_offset: r.offset,
  };
}
