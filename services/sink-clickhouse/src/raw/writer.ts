// Writes ONE batch of one partition to events_raw (S4-F1). Everything it talks to is injected (unit-tested).
//
//   1. Prefetch the Avro writer schemas of the batch. Registry down -> throw (retryable: the batch is retried
//      later, never dead-lettered).
//   2. Decode + validate every record (packages/sink-common parseMessage, the same rules as the Postgres sink).
//      Poison records (undecodable, invalid) are dead-lettered: events.dlq + dlq_meta, acknowledged BEFORE the insert
//      (if the process dies in between, the redelivered poison is a counted dlq_meta duplicate, never lost).
//   3. INSERT the good rows as one block with the batch's dedup token.
//      - retryable / config error -> throw: the caller pauses the partition and retries the SAME batch (same token).
//      - permanent error (ClickHouse rejects the DATA) -> bisect: insert each half with its own deterministic
//        sub-token ("<token>/a", "<token>/b"), recursively, until the rows ClickHouse rejects are found one by one;
//        those go to the DLQ (PERMANENT_DB), the rest is stored.
//   The caller commits the Kafka offset only after write() resolved.
//
// With SINK_DLQ_ENABLED=false there is no DLQ: a poison record throws a PoisonBlockedError and blocks its partition
// (the Stage 2 behavior, kept as a switch).

import { chErrorName, classifyChError } from '@eventpulse/clickhouse';
import type { InsertOptions, InsertOutcome } from '@eventpulse/clickhouse';
import type { CrashPointName, FaultInjector } from '@eventpulse/fault-injector';
import { classifyParseCode } from '@eventpulse/retry';
import { parseMessage } from '@eventpulse/sink-common';
import type { DeadLetter, DlqRecorder, DlqSink, EventRow, ParseOptions, RawMessage } from '@eventpulse/sink-common';
import { toRawRow } from './row.js';
import type { RawRow } from './row.js';

export interface Inserter {
  insertBatch(table: string, rows: readonly object[], opts?: InsertOptions): Promise<InsertOutcome>;
}

export interface SchemaPrefetcher {
  prefetch(values: (Buffer | null | undefined)[]): Promise<void>;
}

export class PoisonBlockedError extends Error {
  readonly name = 'PoisonBlockedError';
  constructor(readonly partition: number, readonly offset: string, readonly reason: string) {
    super(`poison record at partition ${partition} offset ${offset} (${reason}) and SINK_DLQ_ENABLED=false: the partition is blocked`);
  }
}

export interface WriteResult {
  /** Records in the batch. */
  records: number;
  /**
   * Rows sent to ClickHouse and acknowledged (records minus poison). A block ClickHouse dropped because of its dedup
   * token is acknowledged too; those are counted from system.query_log by DedupTracker.
   */
  rows: number;
  /** Dead letters by reason (parse code, or the ClickHouse error name). */
  deadLetters: Map<string, number>;
  /** Number of INSERT calls (1 unless the batch was bisected). */
  inserts: number;
  insertMs: number;
  /** received_at of the stored rows (for the ingest -> stored latency histogram). */
  receivedAt: string[];
}

export interface WriterDeps {
  ch: Inserter;
  table: string;
  serde?: SchemaPrefetcher & ParseOptions['serde'];
  acceptJson: boolean;
  valuePath: readonly string[];
  dlq?: { sink: DlqSink; recorder: DlqRecorder };
  faults?: FaultInjector;
  insertSettings?: InsertOptions['settings'];
  insertDelayMs?: number;
  /** query_id for each INSERT of n rows (DedupTracker finds this process's inserts by its prefix). */
  queryId?: (rows: number) => string;
}

const POINT_BEFORE_INSERT: CrashPointName = 'raw-sink:before-insert';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export class RawBatchWriter {
  constructor(private readonly d: WriterDeps) {}

  async write(messages: RawMessage[], token: string | undefined): Promise<WriteResult> {
    const res: WriteResult = { records: messages.length, rows: 0, deadLetters: new Map(), inserts: 0, insertMs: 0, receivedAt: [] };
    if (this.d.serde) await this.d.serde.prefetch(messages.map((m) => m.value));

    const good: { row: RawRow; raw: RawMessage; parsed: EventRow }[] = [];
    const poison: DeadLetter[] = [];
    for (const m of messages) {
      const r = parseMessage(m, { serde: this.d.serde, acceptJson: this.d.acceptJson });
      if (!r.ok) {
        poison.push({ raw: m, errorClass: classifyParseCode(r.error.code), errorCode: r.error.code, errorMessage: r.error.message, attempts: 0, ...ids(m) });
        continue;
      }
      good.push({ row: toRawRow(r.row, this.d.valuePath), raw: m, parsed: r.row });
    }
    await this.deadLetter(poison, res);

    this.d.faults?.hit(POINT_BEFORE_INSERT, { rows: good.length });
    await this.insert(good, token, res);
    return res;
  }

  private async insert(items: { row: RawRow; raw: RawMessage; parsed: EventRow }[], token: string | undefined, res: WriteResult): Promise<void> {
    if (items.length === 0) return;
    try {
      this.d.faults?.maybeFail(POINT_BEFORE_INSERT, () => items.map((i) => i.row.payload));
      if (this.d.insertDelayMs) await sleep(this.d.insertDelayMs);
      const t0 = performance.now();
      res.inserts++;
      await this.d.ch.insertBatch(this.d.table, items.map((i) => i.row), { dedupToken: token, queryId: this.d.queryId?.(items.length), settings: this.d.insertSettings });
      res.insertMs += performance.now() - t0;
      res.rows += items.length;
      for (const i of items) res.receivedAt.push(i.parsed.received_at);
    } catch (e) {
      if (classifyChError(e) !== 'permanent') throw e; // retryable or config: the caller retries the same batch
      if (items.length === 1) {
        const [i] = items;
        await this.deadLetter([{ raw: i.raw, errorClass: 'PERMANENT_DB', errorCode: chErrorName(e), errorMessage: (e as Error).message, attempts: 0, tenantId: i.parsed.tenant_id, eventId: i.parsed.event_id }], res);
        return;
      }
      // Bisect. Deterministic sub-tokens: a retry of the same batch splits the same way, so dedup still holds.
      const mid = Math.ceil(items.length / 2);
      await this.insert(items.slice(0, mid), token && `${token}/a`, res);
      await this.insert(items.slice(mid), token && `${token}/b`, res);
    }
  }

  private async deadLetter(letters: DeadLetter[], res: WriteResult) {
    if (letters.length === 0) return;
    if (!this.d.dlq) throw new PoisonBlockedError(letters[0].raw.partition, letters[0].raw.offset, letters[0].errorCode);
    const published = await this.d.dlq.sink.publish(letters);
    await this.d.dlq.recorder.record(published);
    for (const l of letters) res.deadLetters.set(l.errorCode, (res.deadLetters.get(l.errorCode) ?? 0) + 1);
  }
}

/** Best effort tenant / event id of an undecodable record (for dlq_meta), from a JSON value. */
function ids(m: RawMessage): { tenantId?: string; eventId?: string } {
  if (!m.value || m.value[0] !== 0x7b) return {};
  try {
    const v = JSON.parse(m.value.toString('utf8'));
    return { tenantId: typeof v?.tenant_id === 'string' ? v.tenant_id : undefined, eventId: typeof v?.event_id === 'string' ? v.event_id : undefined };
  } catch {
    return {};
  }
}
