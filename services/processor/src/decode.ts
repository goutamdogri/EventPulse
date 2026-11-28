// One fetched record -> one engine event (S4-F2). The SAME decoder and validation as the sinks
// (packages/sink-common parseMessage: Avro by registry id, or Stage 2 JSON), and the SAME value extraction as the raw
// sink (packages/windowing extractValue), so the processor and the SQL reference over events_raw agree on every field.

import { classifyParseCode } from '@eventpulse/retry';
import { parseMessage } from '@eventpulse/sink-common';
import type { DeadLetter, EventRow, ParseOptions, RawMessage } from '@eventpulse/sink-common';
import { extractValue } from '@eventpulse/windowing';
import type { EngineEvent } from '@eventpulse/windowing';

/** row: the full parsed record (payload, schema version), kept for the side output. */
export type Decoded = { ok: true; event: EngineEvent; row: EventRow } | { ok: false; letter: DeadLetter };

export function decodeRecord(m: RawMessage, opts: ParseOptions, valuePath: readonly string[]): Decoded {
  const r = parseMessage(m, opts);
  if (!r.ok) return { ok: false, letter: { raw: m, errorClass: classifyParseCode(r.error.code), errorCode: r.error.code, errorMessage: r.error.message, attempts: 0 } };
  const row = r.row;
  const v = extractValue(row.payload_obj ?? JSON.parse(row.payload), valuePath);
  return {
    ok: true,
    row,
    event: {
      tenantId: row.tenant_id,
      eventId: row.event_id.toLowerCase(),
      type: row.type,
      occurredAtMs: Date.parse(row.occurred_at),
      receivedAtMs: Date.parse(row.received_at),
      value: v.value,
      hasValue: v.hasValue,
    },
  };
}
