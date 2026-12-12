import { SeqTracker, formatEventId, parseEventId } from './sequence.js';

describe('SeqTracker (client gap detector)', () => {
  it('snapshot sets the base; updates apply in order; duplicates are ignored', () => {
    const t = new SeqTracker();
    expect(t.onFrame({ type: 'update', seq: 2 })).toBe('ignore'); // no base yet
    expect(t.onFrame({ type: 'snapshot', seq: 1 })).toBe('apply');
    expect(t.onFrame({ type: 'update', seq: 2 })).toBe('apply');
    expect(t.onFrame({ type: 'update', seq: 3 })).toBe('apply');
    expect(t.onFrame({ type: 'update', seq: 3 })).toBe('ignore');
    expect(t.onFrame({ type: 'update', seq: 1 })).toBe('ignore');
    expect(t.last).toBe(3);
  });

  it('a gap is reported once; updates after it are ignored until a snapshot', () => {
    const t = new SeqTracker();
    t.onFrame({ type: 'snapshot', seq: 1 });
    expect(t.onFrame({ type: 'update', seq: 3 })).toBe('gap');
    expect(t.resyncing).toBe(true);
    expect(t.onFrame({ type: 'update', seq: 4 })).toBe('ignore');
    expect(t.onFrame({ type: 'snapshot', seq: 5 })).toBe('apply');
    expect(t.resyncing).toBe(false);
    expect(t.onFrame({ type: 'update', seq: 6 })).toBe('apply');
  });

  it('a server resync marks the base gone; the following snapshot restores it', () => {
    const t = new SeqTracker();
    t.onFrame({ type: 'snapshot', seq: 1 });
    t.onFrame({ type: 'update', seq: 2 });
    expect(t.onFrame({ type: 'resync', seq: 3 })).toBe('ignore');
    expect(t.onFrame({ type: 'update', seq: 4 })).toBe('ignore');
    expect(t.onFrame({ type: 'snapshot', seq: 4 })).toBe('apply');
    expect(t.onFrame({ type: 'update', seq: 5 })).toBe('apply');
  });

  it('resume: starts from the last applied seq; a replay overlapping it is deduplicated', () => {
    const t = new SeqTracker(7);
    expect(t.onFrame({ type: 'resumed' })).toBe('ignore'); // no seq
    expect(t.onFrame({ type: 'update', seq: 6 })).toBe('ignore');
    expect(t.onFrame({ type: 'update', seq: 8 })).toBe('apply');
  });

  it('property: any order of delivery never applies an update on a wrong base', () => {
    let seed = 42;
    const rnd = () => ((seed = (seed * 1103515245 + 12345) % 2 ** 31) / 2 ** 31);
    for (let round = 0; round < 500; round++) {
      const t = new SeqTracker();
      t.onFrame({ type: 'snapshot', seq: 1 });
      let applied = 1;
      for (let i = 0; i < 30; i++) {
        const seq = 1 + Math.floor(rnd() * 30);
        const a = t.onFrame({ type: 'update', seq });
        if (a === 'apply') {
          expect(seq).toBe(applied + 1);
          applied = seq;
        }
        if (a === 'gap') break;
      }
    }
  });
});

describe('SeqTracker.onResumed', () => {
  it('a resume from the last applied seq closes an outstanding gap (the replay fills it)', () => {
    const t = new SeqTracker();
    t.onFrame({ type: 'snapshot', seq: 1 });
    t.onFrame({ type: 'update', seq: 2 });
    expect(t.onFrame({ type: 'update', seq: 4 })).toBe('gap');
    t.onResumed(2);
    expect(t.resyncing).toBe(false);
    expect(t.onFrame({ type: 'update', seq: 3 })).toBe('apply');
    expect(t.onFrame({ type: 'update', seq: 4 })).toBe('apply');
  });
  it('a resume from another seq leaves it resyncing', () => {
    const t = new SeqTracker(5);
    t.onFrame({ type: 'update', seq: 7 });
    t.onResumed(3);
    expect(t.resyncing).toBe(true);
  });
});

describe('SSE event ids', () => {
  it('round trip, including no subscriptions', () => {
    const e = { boot: 'a1b2c3d4e5f6', session: 'AbC_d-123456789012345678', seqs: [1, 17, 4] };
    expect(parseEventId(formatEventId(e))).toEqual(e);
    expect(parseEventId(formatEventId({ ...e, seqs: [] }))).toEqual({ ...e, seqs: [] });
  });
  it('rejects anything else', () => {
    for (const bad of [undefined, 3, '', 'x', 'a.b', 'a.b.1,,2', 'a.b.-1', 'a b.c.1', 'a.b.1.2', 'a.b.' + '1,'.repeat(2000) + '1']) expect(parseEventId(bad)).toBeNull();
  });
});
