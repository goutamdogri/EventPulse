// S4-F5: the checkpoint store against Postgres: one transaction, fenced on the previous checkpoint_id.
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { CheckpointStore, CorruptCheckpointError } from '../src/checkpoint/store.js';
import type { CheckpointWrite } from '../src/checkpoint/store.js';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, max: 4 });
afterAll(() => pool.end());

const w = (o: Partial<CheckpointWrite> & Pick<CheckpointWrite, 'prev' | 'next'>): CheckpointWrite => ({
  partition: 0, offset: '100', watermarkMs: 1_000, maxEventTs: 11_000, idle: false, owner: 'a', format: 1, state: Buffer.from(`state-${o.next}`), ...o,
});
const ids = async (store: CheckpointStore) => {
  const r = await pool.query('SELECT (SELECT checkpoint_id FROM processor_checkpoint WHERE processor_id = $1 AND partition = 0) AS c, (SELECT checkpoint_id FROM processor_state WHERE processor_id = $1 AND partition = 0) AS s', [store.processorId]);
  return [r.rows[0].c === null ? null : Number(r.rows[0].c), r.rows[0].s === null ? null : Number(r.rows[0].s)];
};

describe('checkpoint store', () => {
  it('first write inserts both rows; later writes need the previous id; load returns the pair', async () => {
    const s = new CheckpointStore(pool, `it-${randomUUID()}`);
    expect(await s.load(0)).toBeNull();
    expect(await s.write(w({ prev: null, next: 1 }))).toBe('ok');
    expect(await s.write(w({ prev: 1, next: 2, offset: '250', state: Buffer.from('two') }))).toBe('ok');
    const r = await s.load(0);
    expect(r).toMatchObject({ checkpointId: 2, offset: '250', watermarkMs: 1_000, maxEventTs: 11_000, idle: false, owner: 'a', format: 1, sizeBytes: 3 });
    expect(r!.state.toString()).toBe('two');
    expect(await s.watermarks()).toMatchObject([{ partition: 0, watermarkMs: 1_000, idle: false, checkpointId: 2 }]);
  });

  it('[G15.zombie-fenced] a stale previous id (a zombie) touches 0 rows: fenced, rolled back, the newer checkpoint intact', async () => {
    const s = new CheckpointStore(pool, `it-${randomUUID()}`);
    await s.write(w({ prev: null, next: 1 }));
    await s.write(w({ prev: 1, next: 2, owner: 'new' }));
    expect(await s.write(w({ prev: 1, next: 2, owner: 'zombie', state: Buffer.from('zombie') }))).toBe('fenced');
    expect(await s.write(w({ prev: null, next: 1, owner: 'zombie' }))).toBe('fenced'); // a second "first" writer too
    const r = await s.load(0);
    expect([r!.checkpointId, r!.owner, r!.state.toString()]).toEqual([2, 'new', 'state-2']);
  });

  it('[G15.claim-fences] claim: a new owner bumps the id, so the old owner (still holding it) is the one fenced', async () => {
    const s = new CheckpointStore(pool, `it-${randomUUID()}`);
    await s.write(w({ prev: null, next: 1, owner: 'old' }));
    expect(await s.claim(0, 1, 'new')).toBe(2);
    expect(await s.write(w({ prev: 1, next: 2, owner: 'old' }))).toBe('fenced');
    expect(await s.write(w({ prev: 2, next: 3, owner: 'new' }))).toBe('ok');
    expect(await s.claim(0, 2, 'late')).toBeNull(); // lost race: someone moved it
    expect(await ids(s)).toEqual([3, 3]);
  });

  it('a failure between the two updates (the during-checkpoint point) rolls back: both rows keep the old id', async () => {
    let fail = false;
    const s = new CheckpointStore(pool, `it-${randomUUID()}`, () => {
      if (fail) throw new Error('killed inside the transaction');
    });
    await s.write(w({ prev: null, next: 1 }));
    fail = true;
    await expect(s.write(w({ prev: 1, next: 2, state: Buffer.from('half') }))).rejects.toThrow(/killed/);
    expect(await ids(s)).toEqual([1, 1]);
    expect((await s.load(0))!.state.toString()).toBe('state-1');
  });

  it('a pair with different ids, or a single row, is corruption (never silently restored)', async () => {
    const s = new CheckpointStore(pool, `it-${randomUUID()}`);
    await s.write(w({ prev: null, next: 1 }));
    await pool.query('UPDATE processor_state SET checkpoint_id = 9 WHERE processor_id = $1', [s.processorId]);
    await expect(s.load(0)).rejects.toThrow(CorruptCheckpointError);
    await pool.query('DELETE FROM processor_state WHERE processor_id = $1', [s.processorId]);
    await expect(s.load(0)).rejects.toThrow(/checkpoint_id 1 vs state null/);
  });

  it('deleteAll forgets every partition of one processor id only', async () => {
    const a = new CheckpointStore(pool, `it-${randomUUID()}`);
    const b = new CheckpointStore(pool, `it-${randomUUID()}`);
    await a.write(w({ prev: null, next: 1 }));
    await a.write(w({ partition: 1, prev: null, next: 1 }));
    await b.write(w({ prev: null, next: 1 }));
    expect(await a.deleteAll()).toBe(2);
    expect(await a.list()).toEqual([]);
    expect(await b.list()).toHaveLength(1);
  });
});
