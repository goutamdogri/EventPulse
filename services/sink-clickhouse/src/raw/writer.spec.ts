import { randomUUID } from 'node:crypto';
import { ClickHouseError } from '@clickhouse/client';
import { encodeEvent } from '@eventpulse/kafka-config';
import type { InsertOptions, InsertOutcome } from '@eventpulse/clickhouse';
import type { DeadLetter, PublishedLetter, RawMessage } from '@eventpulse/sink-common';
import { parseValuePath } from '@eventpulse/windowing';
import { PoisonBlockedError, RawBatchWriter } from './writer.js';
import type { Inserter } from './writer.js';

function msg(offset: number, payload: Record<string, unknown> = { value: offset }): RawMessage {
  const e = encodeEvent({
    tenantId: 'tenant_a',
    event: { event_id: randomUUID(), type: 'x', occurred_at: '2026-11-28T10:00:00.000Z', schema_version: 1, payload },
    receivedAt: new Date('2026-11-28T10:00:01.000Z'),
    requestId: 'r',
    keyMode: 'tenant',
  });
  return { partition: 0, offset: String(offset), key: e.key, value: e.value, headers: e.headers };
}

const poison = (offset: number): RawMessage => ({ partition: 0, offset: String(offset), key: null, value: Buffer.from('{not json'), headers: {} });

/** Fake ClickHouse: block dedup by token like the real server; rejects rows whose payload contains "bad". */
class FakeCh implements Inserter {
  stored: any[] = [];
  calls: { rows: number; token?: string }[] = [];
  seen = new Set<string>();
  failNext: Error[] = [];
  async insertBatch(_table: string, rows: readonly object[], opts: InsertOptions = {}): Promise<InsertOutcome> {
    this.calls.push({ rows: rows.length, token: opts.dedupToken });
    const f = this.failNext.shift();
    if (f) throw f;
    if (rows.some((r: any) => r.payload.includes('bad'))) throw new ClickHouseError({ message: 'Cannot parse', code: '6', type: 'CANNOT_PARSE_TEXT' });
    if (opts.dedupToken && this.seen.has(opts.dedupToken)) return { rows: rows.length, writtenRows: 0, durationMs: 1, queryId: 'q' };
    if (opts.dedupToken) this.seen.add(opts.dedupToken);
    this.stored.push(...rows);
    return { rows: rows.length, writtenRows: rows.length, durationMs: 1, queryId: 'q' };
  }
}

function fakeDlq() {
  const letters: DeadLetter[] = [];
  return {
    letters,
    sink: {
      publish: async (ls: DeadLetter[]): Promise<PublishedLetter[]> => {
        letters.push(...ls);
        return ls.map((letter) => ({ letter, origin: { topic: 'events.raw', partition: 0, offset: letter.raw.offset, firstFailedAt: '' }, failedTopic: 'events.raw', dlqTopic: 'events.dlq', dlqPartition: 0, dlqOffset: '0', failedAt: new Date() }));
      },
    },
    recorder: { record: async (p: PublishedLetter[]) => ({ inserted: p.length, duplicates: 0 }) },
  };
}

const writer = (ch: FakeCh, dlq = fakeDlq(), withDlq = true) =>
  new RawBatchWriter({ ch, table: 'events_raw', acceptJson: true, valuePath: parseValuePath('value'), dlq: withDlq ? { sink: dlq.sink, recorder: dlq.recorder } : undefined });

describe('RawBatchWriter', () => {
  it('inserts the batch as one block with its token', async () => {
    const ch = new FakeCh();
    const r = await writer(ch).write([msg(0), msg(1), msg(2)], 'events.raw:0:0-2');
    expect(ch.calls).toEqual([{ rows: 3, token: 'events.raw:0:0-2' }]);
    expect(r).toMatchObject({ records: 3, rows: 3, inserts: 1 });
    expect(ch.stored.map((s) => [s.value, s.has_value, s.kafka_offset])).toEqual([[0, 1, '0'], [1, 1, '1'], [2, 1, '2']]);
  });

  it('the same batch written again sends the same token (ClickHouse drops the block)', async () => {
    const ch = new FakeCh();
    const w = writer(ch);
    const batch = [msg(0), msg(1)];
    await w.write(batch, 't');
    await w.write(batch, 't');
    expect(ch.calls.map((c) => c.token)).toEqual(['t', 't']);
    expect(ch.stored).toHaveLength(2);
  });

  it('poison records are dead-lettered before the insert; the rest is stored', async () => {
    const ch = new FakeCh();
    const dlq = fakeDlq();
    const r = await writer(ch, dlq).write([msg(0), poison(1), msg(2)], 't');
    expect(dlq.letters.map((l) => [l.raw.offset, l.errorClass, l.errorCode])).toEqual([['1', 'PERMANENT_PARSE', 'invalid_json']]);
    expect(r.deadLetters.get('invalid_json')).toBe(1);
    expect(ch.stored.map((s) => s.kafka_offset)).toEqual(['0', '2']);
  });

  it('a row ClickHouse rejects as data is found by bisecting (deterministic sub-tokens) and dead-lettered alone', async () => {
    const ch = new FakeCh();
    const dlq = fakeDlq();
    const batch = [msg(0), msg(1), msg(2, { value: 1, note: 'bad' }), msg(3), msg(4)];
    const r = await writer(ch, dlq).write(batch, 'T');
    expect(ch.stored.map((s) => s.kafka_offset)).toEqual(['0', '1', '3', '4']);
    expect(dlq.letters.map((l) => [l.raw.offset, l.errorClass, l.errorCode])).toEqual([['2', 'PERMANENT_DB', 'CANNOT_PARSE_TEXT']]);
    // [0..4] fails -> [0,1,2] fails -> [0,1] ok, [2] fails alone (dead-lettered) -> [3,4] ok
    expect(ch.calls.map((c) => c.token)).toEqual(['T', 'T/a', 'T/a/a', 'T/a/b', 'T/b']);
    expect(r.inserts).toBe(5);
  });

  it('a retryable error is thrown to the caller (the batch is retried, nothing dead-lettered)', async () => {
    const ch = new FakeCh();
    const dlq = fakeDlq();
    ch.failNext.push(Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' }));
    await expect(writer(ch, dlq).write([msg(0)], 't')).rejects.toThrow(/ECONNREFUSED/);
    expect(dlq.letters).toHaveLength(0);
    expect(ch.stored).toHaveLength(0);
  });

  it('a config error (unknown table) also blocks instead of dead-lettering', async () => {
    const ch = new FakeCh();
    ch.failNext.push(new ClickHouseError({ message: 'no table', code: '60', type: 'UNKNOWN_TABLE' }));
    await expect(writer(ch).write([msg(0), msg(1)], 't')).rejects.toThrow(/no table/);
    expect(ch.calls).toHaveLength(1);
  });

  it('without a DLQ a poison record blocks the partition', async () => {
    await expect(writer(new FakeCh(), fakeDlq(), false).write([msg(0), poison(1)], 't')).rejects.toBeInstanceOf(PoisonBlockedError);
  });

  it('a batch of only poison sends no INSERT', async () => {
    const ch = new FakeCh();
    const r = await writer(ch).write([poison(0)], 't');
    expect(ch.calls).toHaveLength(0);
    expect(r).toMatchObject({ records: 1, rows: 0, inserts: 0 });
  });
});

// S6-F7 (step 7a) key audit: salted records (key tenant:bucket) are stored under the envelope's tenant.
describe('RawBatchWriter with salted keys', () => {
  it('tenant_id of every row is the envelope tenant, not the key', async () => {
    const ch = new FakeCh();
    const batch: RawMessage[] = [0, 1, 2].map((i) => {
      const e = encodeEvent({
        tenantId: 'hot_t',
        event: { event_id: randomUUID(), type: 'x', occurred_at: '2026-11-28T10:00:00.000Z', schema_version: 1, payload: { value: i } },
        receivedAt: new Date('2026-11-28T10:00:01.000Z'),
        requestId: 'r',
        keyMode: 'tenant',
        saltBuckets: 4,
      });
      return { partition: i, offset: String(i), key: e.key, value: e.value, headers: e.headers };
    });
    expect(batch.every((m) => /^hot_t:[0-3]$/.test(String(m.key)))).toBe(true);
    await writer(ch).write(batch, 't');
    expect(ch.stored.map((s) => s.tenant_id)).toEqual(['hot_t', 'hot_t', 'hot_t']);
  });
});
