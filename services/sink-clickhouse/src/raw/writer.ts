// Writes ONE batch of one partition to one ClickHouse table (S4-F1; generic over the record decoder since S4-F3, so
// the raw and the late roles share batching, dedup tokens, bisect and DLQ). Everything it talks to is injected.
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
//   ROUTED roles (agg, S4-F6): a decoder may name each row's table. The batch is then split per table (sorted by
//   name) and each part is ONE insert with the token "<token>#<table>": a retried batch splits the same way, so each
//   part is dropped by its own token.
//   The caller commits the Kafka offset only after write() resolved.
//
// With SINK_DLQ_ENABLED=false there is no DLQ: a poison record throws a PoisonBlockedError and blocks its partition
// (the Stage 2 behavior, kept as a switch).

import { chErrorName, classifyChError } from '@eventpulse/clickhouse';
import type { InsertOptions, InsertOutcome } from '@eventpulse/clickhouse';
import type { CrashPointName, FaultInjector } from '@eventpulse/fault-injector';
import { classifyParseCode } from '@eventpulse/retry';
import { parseMessage } from '@eventpulse/sink-common';
import type { DeadLetter, DlqRecorder, DlqSink, ParseOptions, RawMessage } from '@eventpulse/sink-common';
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

/** One record decoded for a table: the row to insert, or a dead letter. */
export type Decoded<Row> =
  | {
      ok: true;
      row: Row;
      /** Routed roles: the table of this row (default: the writer's table). */
      table?: string;
      raw: RawMessage;
      tenantId: string;
      eventId: string;
      receivedAt: string;
      /** for injected-error markers */
      marker: string;
    }
  | { ok: false; letter: DeadLetter; skip?: undefined }
  /** not a row and not an error (the processor's watermark punctuation on aggregates.out): consumed, nothing written */
  | { ok: false; skip: true; letter?: undefined };

/** How a role turns records into rows (raw: events.raw -> events_raw; late: events.late -> late_events). */
export interface RecordDecoder<Row> {
  /** Fetch the Avro writer schemas of the batch first; throws RegistryUnavailableError when it cannot (retried). */
  prefetch?(values: (Buffer | null | undefined)[]): Promise<void>;
  decode(m: RawMessage): Decoded<Row>;
}

export interface BatchWriterDeps<Row> {
  ch: Inserter;
  table: string;
  decoder: RecordDecoder<Row>;
  dlq?: { sink: DlqSink; recorder: DlqRecorder };
  /** Crash / error injection at "<role>-sink:before-insert" (raw role only). */
  faults?: FaultInjector;
  faultPoint?: CrashPointName;
  insertSettings?: InsertOptions['settings'];
  insertDelayMs?: number;
  /** query_id for each INSERT of n rows (DedupTracker finds this process's inserts by its prefix). */
  queryId?: (rows: number) => string;
  /** Called with the rows of every acknowledged INSERT (role-specific metrics). */
  onInserted?: (table: string, rows: readonly Row[]) => void;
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
  queryId?: (rows: number) => string;
}

const POINT_BEFORE_INSERT: CrashPointName = 'raw-sink:before-insert';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

type Good<Row> = Extract<Decoded<Row>, { ok: true }>;

/** Writes ONE batch of one partition to one table (see the header). */
export class BatchWriter<Row extends object> {
  constructor(private readonly d: BatchWriterDeps<Row>) {}

  async write(messages: RawMessage[], token: string | undefined): Promise<WriteResult> {
    const res: WriteResult = { records: messages.length, rows: 0, deadLetters: new Map(), inserts: 0, insertMs: 0, receivedAt: [] };
    if (this.d.decoder.prefetch) await this.d.decoder.prefetch(messages.map((m) => m.value));

    const good: Good<Row>[] = [];
    const poison: DeadLetter[] = [];
    for (const m of messages) {
      const r = this.d.decoder.decode(m);
      if (r.ok) good.push(r);
      else if (!r.skip) poison.push(r.letter);
    }
    await this.deadLetter(poison, res);

    if (this.d.faultPoint) this.d.faults?.hit(this.d.faultPoint, { rows: good.length });
    if (!good.some((g) => g.table !== undefined)) {
      await this.insert(this.d.table, good, token, res);
      return res;
    }
    const byTable = new Map<string, Good<Row>[]>();
    for (const g of good) {
      const t = g.table ?? this.d.table;
      byTable.set(t, [...(byTable.get(t) ?? []), g]);
    }
    for (const t of [...byTable.keys()].sort()) await this.insert(t, byTable.get(t)!, token && `${token}#${t}`, res);
    return res;
  }

  private async insert(table: string, items: Good<Row>[], token: string | undefined, res: WriteResult): Promise<void> {
    if (items.length === 0) return;
    try {
      if (this.d.faultPoint) this.d.faults?.maybeFail(this.d.faultPoint, () => items.map((i) => i.marker));
      if (this.d.insertDelayMs) await sleep(this.d.insertDelayMs);
      const t0 = performance.now();
      res.inserts++;
      const rows = items.map((i) => i.row);
      await this.d.ch.insertBatch(table, rows, { dedupToken: token, queryId: this.d.queryId?.(items.length), settings: this.d.insertSettings });
      res.insertMs += performance.now() - t0;
      res.rows += items.length;
      this.d.onInserted?.(table, rows);
      for (const i of items) res.receivedAt.push(i.receivedAt);
    } catch (e) {
      if (classifyChError(e) !== 'permanent') throw e; // retryable or config: the caller retries the same batch
      if (items.length === 1) {
        const [i] = items;
        await this.deadLetter([{ raw: i.raw, errorClass: 'PERMANENT_DB', errorCode: chErrorName(e), errorMessage: (e as Error).message, attempts: 0, tenantId: i.tenantId, eventId: i.eventId }], res);
        return;
      }
      // Bisect. Deterministic sub-tokens: a retry of the same batch splits the same way, so dedup still holds.
      const mid = Math.ceil(items.length / 2);
      await this.insert(table, items.slice(0, mid), token && `${token}/a`, res);
      await this.insert(table, items.slice(mid), token && `${token}/b`, res);
    }
  }

  private async deadLetter(letters: DeadLetter[], res: WriteResult) {
    if (letters.length === 0) return;
    if (!this.d.dlq) throw new PoisonBlockedError(letters[0].raw.partition, letters[0].raw.offset, letters[0].errorCode);
    const published = await this.d.dlq.sink.publish(letters);
    // S4-F9: the dead-letter crash points (moved here from consumer-sink). A crash after the publish re-publishes the
    // records after the restart (a DLQ duplicate, one dlq_meta row: its unique source key).
    this.d.faults?.hit('dlq:after-dlq-publish-before-meta', { rows: letters.length });
    await this.d.dlq.recorder.record(published);
    this.d.faults?.hit('dlq:after-meta-before-commit', { rows: letters.length });
    for (const l of letters) res.deadLetters.set(l.errorCode, (res.deadLetters.get(l.errorCode) ?? 0) + 1);
  }
}

/** events.raw records -> events_raw rows (packages/sink-common parseMessage, the same rules as every consumer). */
export function rawDecoder(d: Pick<WriterDeps, 'serde' | 'acceptJson' | 'valuePath'>): RecordDecoder<RawRow> {
  return {
    prefetch: d.serde ? (values) => d.serde!.prefetch(values) : undefined,
    decode(m) {
      const r = parseMessage(m, { serde: d.serde, acceptJson: d.acceptJson });
      if (!r.ok) return { ok: false, letter: { raw: m, errorClass: classifyParseCode(r.error.code), errorCode: r.error.code, errorMessage: r.error.message, attempts: 0, ...ids(m) } };
      const row = toRawRow(r.row, d.valuePath);
      return { ok: true, row, raw: m, tenantId: r.row.tenant_id, eventId: r.row.event_id, receivedAt: r.row.received_at, marker: row.payload };
    },
  };
}

/** The raw role's writer (events.raw -> events_raw), with the raw-sink:before-insert fault point. */
export class RawBatchWriter extends BatchWriter<RawRow> {
  constructor(d: WriterDeps) {
    super({ ch: d.ch, table: d.table, decoder: rawDecoder(d), dlq: d.dlq, faults: d.faults, faultPoint: POINT_BEFORE_INSERT, insertSettings: d.insertSettings, insertDelayMs: d.insertDelayMs, queryId: d.queryId });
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
