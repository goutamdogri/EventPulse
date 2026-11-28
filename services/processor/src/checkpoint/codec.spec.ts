// S4-F5: checkpoint format 1. Round trip over generated engine states (+-Infinity, nulls, bytes), header, versions.
import fc from 'fast-check';
import { WindowEngine, parseWindowSpecs } from '@eventpulse/windowing';
import { CheckpointFormatError, decodeCheckpoint, decodeHeader, encodeCheckpoint, fromJson, toJson, windowsConfigHash } from './codec.js';
import type { CheckpointBody } from './codec.js';

const T = Date.parse('2026-11-28T00:00:00Z');
const specs = parseWindowSpecs();
const header = { processorId: 'processor-1', partition: 4, checkpointId: 7, offset: '12345', windowsConfigHash: 'abc', createdAt: '2026-11-28T00:00:00.000Z' };

function engineFrom(events: { dt: number; v: number; has: boolean; id: number }[], wmUp: number) {
  const e = new WindowEngine(4, specs, { allowedLatenessMs: 120_000, dedup: true });
  for (const x of events) e.onEvent({ tenantId: 'a|b\\c', eventId: `e${x.id}`, type: 't', occurredAtMs: T + x.dt, receivedAtMs: T + x.dt + 3, value: x.has ? x.v : 0, hasValue: x.has }, T + wmUp);
  e.collect(T + wmUp, { early: true });
  return e;
}

describe('checkpoint codec', () => {
  it('property: decode(encode(state)) deep-equals the state (Infinity, null min/max, dedup ids, pending)', () => {
    const ev = fc.record({ dt: fc.integer({ min: 0, max: 7_200_000 }), v: fc.double({ min: -1e6, max: 1e6, noNaN: true }), has: fc.boolean(), id: fc.integer({ min: 0, max: 500 }) });
    fc.assert(
      fc.property(fc.array(ev, { maxLength: 80 }), fc.integer({ min: -60_000, max: 3_600_000 }), (events, wmUp) => {
        const engine = engineFrom(events, wmUp).toSnapshot();
        const body: CheckpointBody = { engine, clock: { maxEventTs: events.length ? T : Number.NEGATIVE_INFINITY }, outbox: { late: [], letters: [] } };
        const { header: h, body: b } = decodeCheckpoint(encodeCheckpoint(header, body));
        expect(h).toEqual({ format: 1, ...header });
        expect(b).toEqual(body);
      }),
      { numRuns: 200 },
    );
  });

  it('keeps bytes (dead letters) and non-finite numbers', () => {
    const letter = { raw: { partition: 1, offset: '9', key: Buffer.from('k'), value: Buffer.from([0, 1, 255]), headers: { received_at: Buffer.from('x'), s: 'y' } }, errorClass: 'PERMANENT_PARSE', errorCode: 'bad_json', errorMessage: 'm', attempts: 0 };
    const x = { a: Number.POSITIVE_INFINITY, b: Number.NEGATIVE_INFINITY, c: Number.NaN, d: null, e: [letter] };
    const y = fromJson<typeof x>(toJson(x));
    expect(y.a).toBe(Infinity);
    expect(y.b).toBe(-Infinity);
    expect(y.c).toBeNaN();
    expect(y.d).toBeNull();
    expect(Buffer.isBuffer(y.e[0].raw.value)).toBe(true);
    expect(y.e[0]).toEqual(letter);
  });

  it('the header is readable without inflating the body; bad magic, unknown format and truncation are rejected', () => {
    const buf = encodeCheckpoint(header, { engine: new WindowEngine(4, specs).toSnapshot(), clock: { maxEventTs: 0 }, outbox: { late: [], letters: [] } });
    expect(decodeHeader(buf)).toMatchObject({ format: 1, checkpointId: 7, offset: '12345' });
    expect(() => decodeHeader(Buffer.from('nope, not a checkpoint'))).toThrow(CheckpointFormatError);
    const v2 = Buffer.from(buf);
    v2[4] = 2;
    expect(() => decodeHeader(v2)).toThrow(/format 2 is not supported/);
    expect(() => decodeCheckpoint(buf.subarray(0, buf.length - 10))).toThrow(CheckpointFormatError);
  });

  it('windowsConfigHash: changes with the windows, the lateness or the value field, not with anything else', () => {
    const base = { windows: specs, allowedLatenessMs: 120_000, valueField: 'value' };
    const h = windowsConfigHash(base);
    expect(windowsConfigHash({ ...base })).toBe(h);
    expect(windowsConfigHash({ ...base, windows: parseWindowSpecs('1m:60000:60000') })).not.toBe(h);
    expect(windowsConfigHash({ ...base, allowedLatenessMs: 60_000 })).not.toBe(h);
    expect(windowsConfigHash({ ...base, valueField: 'amount' })).not.toBe(h);
  });
});
