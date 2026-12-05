import { beginTx, poolConfig, setLocalSql, withTx } from './pool.js';

describe('poolConfig', () => {
  it('sets no startup parameter except application_name; defaults per kind', () => {
    const c = poolConfig({ url: 'postgres://u:p@h:6432/db', name: 'svc' });
    expect(c).toEqual({ connectionString: 'postgres://u:p@h:6432/db', max: 4, connectionTimeoutMillis: 3000, idleTimeoutMillis: 30000, application_name: 'svc' });
    const s = poolConfig({ url: 'postgres://u:p@h:6432/db_session', name: 'svc', kind: 'session' });
    expect(s.max).toBe(2);
    expect(s.application_name).toBe('svc:session');
    for (const k of ['statement_timeout', 'lock_timeout', 'idle_in_transaction_session_timeout', 'options']) expect(k in c).toBe(false);
  });

  it('queryTimeoutMs becomes the client-side query_timeout (never a server startup parameter)', () => {
    expect(poolConfig({ url: 'postgres://h/db', name: 'a', queryTimeoutMs: 5000 }).query_timeout).toBe(5000);
    expect('query_timeout' in poolConfig({ url: 'postgres://h/db', name: 'a', queryTimeoutMs: 0 })).toBe(false);
  });

  it('refuses smuggled startup parameters', () => {
    expect(() => poolConfig({ url: 'postgres://h/db', name: 'a', statement_timeout: 5 } as never)).toThrow(/startup parameter/);
    expect(() => poolConfig({ url: 'postgres://h/db', name: 'a', options: '-c x=1' } as never)).toThrow(/startup parameter/);
  });

  it('truncates application_name to 63 bytes', () => {
    expect(Buffer.byteLength(poolConfig({ url: 'postgres://h/db', name: 'p'.repeat(80) }).application_name!)).toBe(63);
  });
});

describe('setLocalSql', () => {
  it('inlines a validated integer', () => {
    expect(setLocalSql('statement_timeout', 5000)).toBe('SET LOCAL statement_timeout = 5000');
    expect(setLocalSql('lock_timeout', 0)).toBe('SET LOCAL lock_timeout = 0');
    expect(() => setLocalSql('statement_timeout', -1)).toThrow();
    expect(() => setLocalSql('statement_timeout', 1.5)).toThrow();
    expect(() => setLocalSql('statement_timeout', '1; DROP TABLE x' as never)).toThrow();
  });
});

const fakeClient = (fail?: string) => {
  const sql: string[] = [];
  return {
    sql,
    released: [] as boolean[],
    async query(q: string) {
      sql.push(q);
      if (fail && q.startsWith(fail)) throw new Error(`fail ${q}`);
      return { rows: [] };
    },
    release(broken?: boolean) {
      this.released.push(!!broken);
    },
  };
};

describe('withTx / beginTx', () => {
  it('BEGIN, SET LOCAL timeouts, fn, COMMIT', async () => {
    const c = fakeClient();
    const pool = { connect: async () => c } as never;
    const out = await withTx(pool, async (tx) => (await tx.query('SELECT 1'), 42), { statementTimeoutMs: 5000, lockTimeoutMs: 2000 });
    expect(out).toBe(42);
    expect(c.sql).toEqual(['BEGIN', 'SET LOCAL statement_timeout = 5000', 'SET LOCAL lock_timeout = 2000', 'SELECT 1', 'COMMIT']);
    expect(c.released).toEqual([false]);
  });

  it('ROLLBACK on error; a client whose ROLLBACK fails is destroyed', async () => {
    const c = fakeClient('SELECT');
    await expect(withTx({ connect: async () => c } as never, async (tx) => tx.query('SELECT 1'))).rejects.toThrow(/fail/);
    expect(c.sql).toEqual(['BEGIN', 'SELECT 1', 'ROLLBACK']);
    expect(c.released).toEqual([false]);
    const d = fakeClient('ROLLBACK');
    await expect(withTx({ connect: async () => d } as never, async () => { throw new Error('boom'); })).rejects.toThrow('boom');
    expect(d.released).toEqual([true]);
  });

  it('isolation level', async () => {
    const c = fakeClient();
    await beginTx(c as never, { isolation: 'REPEATABLE READ' });
    expect(c.sql).toEqual(['BEGIN ISOLATION LEVEL REPEATABLE READ']);
  });
});
