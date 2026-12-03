// G2 storage idempotency on ClickHouse (S4-F9: moved here from consumer-sink's BatchWriter suite when the Postgres
// sink was retired). The raw role's BatchWriter against the ClickHouse TEST database, no Kafka.
//
// What "stored once" means on events_raw (ReplacingMergeTree(inserted_at), ORDER BY (tenant_id, type, occurred_at,
// event_id), non_replicated_deduplication_window = 1000):
//   - the same batch again (same dedup token): ClickHouse drops the whole block; nothing is stored, not even a copy.
//   - the same events in another batch: stored as copies; a correct query (FINAL) sees one row; the merge removes them.
//   - (tenant_id, event_id) is the identity: the same event_id under two tenants is two events.
//   - a reused event_id with other content: still one row under FINAL if the sorting key is the same, and the LATER
//     copy wins (inserted_at is the version). If type or occurred_at differ the sorting key differs and both rows
//     stay: a client bug the API rejects inside its idempotency window (G8), documented as not guaranteed.
import { randomUUID } from 'node:crypto';
import { encodeEvent } from '@eventpulse/kafka-config';
import type { RawMessage } from '@eventpulse/sink-common';
import { RawBatchWriter } from '../src/raw/writer.js';
import { ChProbe } from './helpers.js';

const TENANT = `keys_e2e_${randomUUID().slice(0, 8)}`;
const OCCURRED_AT = '2026-11-12T10:00:00.000Z';
let offset = 0;

function message(o: { event_id?: string; tenant?: string; type?: string; occurred_at?: string; payload?: Record<string, unknown> } = {}): RawMessage {
  const enc = encodeEvent({
    tenantId: o.tenant ?? TENANT,
    event: { event_id: o.event_id ?? randomUUID(), type: o.type ?? 'order.created', occurred_at: o.occurred_at ?? OCCURRED_AT, schema_version: 1, payload: o.payload ?? { a: 1, nested: { quote: 'he said "hi"', list: [1, 2] } } },
    receivedAt: new Date('2026-11-22T05:00:00.123Z'),
    requestId: 'keys-e2e',
    keyMode: 'event',
  });
  return { partition: 0, offset: String(offset++), key: enc.key, value: enc.value, headers: enc.headers };
}
const idOf = (m: RawMessage) => JSON.parse(m.value!.toString()).event_id as string;

describe('G2 storage idempotency (raw BatchWriter, real ClickHouse)', () => {
  const probe = new ChProbe();
  const writer = new RawBatchWriter({ ch: probe.ch, table: 'events_raw', acceptJson: true, valuePath: ['value'] });
  const token = () => `keys-e2e-${randomUUID()}`;
  /** Order-independent fingerprint of what a correct query sees for a tenant (every event column). */
  const fingerprint = async (tenant = TENANT) =>
    (
      await probe.ch.query<{ n: string; md5: string }>(
        `SELECT count() AS n, lower(hex(MD5(arrayStringConcat(arraySort(groupArray(concat(toString(event_id), '|', type, '|', toString(occurred_at), '|', toString(received_at), '|', payload))), ',')))) AS md5
           FROM events_raw FINAL WHERE tenant_id = {tenant:String}`,
        { tenant },
      )
    )[0];

  afterAll(async () => {
    await probe.ch.command('DELETE FROM events_raw WHERE startsWith(tenant_id, {p:String})', { p: TENANT });
    await probe.close();
  });

  it('inserts 100 rows in one INSERT', async () => {
    const msgs = Array.from({ length: 100 }, () => message());
    const r = await writer.write(msgs, token());
    expect(r).toMatchObject({ records: 100, rows: 100, inserts: 1 });
    expect(r.deadLetters.size).toBe(0);
    expect(await probe.countFinal(TENANT)).toBe(100);
  });

  it('[G2.same-chunk-twice] the same batch again (same token): the block is dropped, nothing stored, not even a copy; the same events in another batch: one row under FINAL, merged away', async () => {
    const msgs = Array.from({ length: 100 }, () => message());
    const t = token();
    await writer.write(msgs, t);
    const before = await fingerprint();
    const storedBefore = await probe.count(TENANT);
    await writer.write(msgs, t); // a retried / re-read batch: same records, same token
    expect(await probe.count(TENANT)).toBe(storedBefore); // dropped by ClickHouse
    expect(await fingerprint()).toEqual(before);
    await writer.write(msgs, token()); // the same events re-sent in another batch: stored as copies
    expect(await probe.count(TENANT)).toBe(storedBefore + 100);
    expect(await fingerprint()).toEqual(before); // FINAL: unchanged
    await probe.optimize();
    expect(await probe.count(TENANT)).toBe(storedBefore); // the merge removed the copies
    expect(await fingerprint()).toEqual(before);
  });

  it('a duplicate inside one batch: one row under FINAL', async () => {
    const a = message();
    await writer.write([a, message(), { ...a, offset: String(offset++) }], token());
    expect(Number((await probe.ch.query<{ n: string }>('SELECT count() AS n FROM events_raw FINAL WHERE tenant_id = {t:String} AND event_id = {id:UUID}', { t: TENANT, id: idOf(a) }))[0].n)).toBe(1);
  });

  it('[G2.tenant-scope] the same event_id under two tenants is stored twice', async () => {
    const id = randomUUID();
    const r = await writer.write([message({ event_id: id }), message({ event_id: id, tenant: `${TENANT}_b` })], token());
    expect(r.rows).toBe(2);
    const n = await probe.ch.query<{ t: string }>('SELECT tenant_id AS t FROM events_raw FINAL WHERE event_id = {id:UUID} ORDER BY t', { id });
    expect(n.map((x) => x.t)).toEqual([TENANT, `${TENANT}_b`]);
  });

  it('[G2.conflict] same key, different content: one row under FINAL and the later copy wins; a different occurred_at is a second row (documented)', async () => {
    const id = randomUUID();
    await writer.write([message({ event_id: id, payload: { v: 'first' } })], token());
    await new Promise((r) => setTimeout(r, 5)); // inserted_at (the version) has millisecond precision
    await writer.write([message({ event_id: id, payload: { v: 'second' } })], token());
    const rows = await probe.ch.query<{ payload: string }>('SELECT payload FROM events_raw FINAL WHERE tenant_id = {t:String} AND event_id = {id:UUID}', { t: TENANT, id });
    expect(rows.map((r) => JSON.parse(r.payload))).toEqual([{ v: 'second' }]); // last write wins (Postgres kept the first)
    // Same event_id, other occurred_at: another sorting key, so ClickHouse keeps both. Not guaranteed (G2), and
    // prevented upstream: the API rejects a reused key with another payload (G8).
    await writer.write([message({ event_id: id, occurred_at: '2026-11-12T11:00:00.000Z', payload: { v: 'second' } })], token());
    expect(Number((await probe.ch.query<{ n: string }>('SELECT count() AS n FROM events_raw FINAL WHERE tenant_id = {t:String} AND event_id = {id:UUID}', { t: TENANT, id }))[0].n)).toBe(2);
  });

  it('stores received_at from the record, the payload text, and inserted_at after received_at', async () => {
    const m = message({ payload: { value: 4.5, s: 'é' } });
    await writer.write([m], token());
    const [r] = await probe.ch.query<any>('SELECT received_at, inserted_at, payload, value, has_value FROM events_raw FINAL WHERE tenant_id = {t:String} AND event_id = {id:UUID}', { t: TENANT, id: idOf(m) });
    expect(r.received_at).toBe('2026-11-22 05:00:00.123');
    expect(JSON.parse(r.payload)).toEqual({ value: 4.5, s: 'é' });
    expect(Number(r.value)).toBe(4.5);
    expect(Number(r.has_value)).toBe(1);
    expect(Date.parse(`${r.inserted_at.replace(' ', 'T')}Z`)).toBeGreaterThan(Date.parse('2026-11-22T05:00:00.123Z'));
  });
});
