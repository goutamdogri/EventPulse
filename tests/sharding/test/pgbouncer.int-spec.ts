// Stage 6 (step 1, S6-F3): what PgBouncer in transaction mode keeps and what it breaks, proved against the running
// PgBouncer (:6432) and the core TEST database. Each case is a row of the compatibility list in
// docs/postgres-notes.md. Uses no tables (the test database's table inventory is checked elsewhere).
//
// Two tests change PgBouncer settings at runtime through the admin console (max_prepared_statements,
// idle_transaction_timeout) and always restore them; the suite runs files serially.

import pg from 'pg';
import { createPool, withTx } from '@eventpulse/pg';

const user = process.env.POSTGRES_USER;
const pass = process.env.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD missing (infra/compose/.env)');
const cred = `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
const BOUNCER = `postgres://${cred}@localhost:6432/eventpulse_test`;
const SESSION = `postgres://${cred}@localhost:6432/eventpulse_test_session`;
const ADMIN = `postgres://${cred}@localhost:6432/pgbouncer`;
const DIRECT = `postgres://${cred}@localhost:5434/eventpulse_test`;

async function client(url: string, extra: Partial<pg.ClientConfig> = {}): Promise<pg.Client> {
  const c = new pg.Client({ connectionString: url, ...extra });
  await c.connect();
  return c;
}

async function admin(sql: string): Promise<Record<string, unknown>[]> {
  // the admin console speaks the simple query protocol only
  const c = await client(ADMIN);
  try {
    return (await c.query(sql)).rows;
  } finally {
    await c.end();
  }
}

async function pid(c: pg.Client | pg.PoolClient): Promise<number> {
  return (await c.query('SELECT pg_backend_pid() AS p')).rows[0].p as number;
}

/** Server connections held by PgBouncer for the test database that hold advisory lock `key` (direct view). */
async function lockHolders(key: number): Promise<number[]> {
  const d = await client(DIRECT);
  try {
    const r = await d.query(
      `SELECT l.pid FROM pg_locks l WHERE l.locktype = 'advisory' AND l.objid = $1 AND l.granted`, [key]);
    return r.rows.map((x) => x.pid as number);
  } finally {
    await d.end();
  }
}

async function terminate(pids: number[]): Promise<void> {
  if (pids.length === 0) return;
  const d = await client(DIRECT);
  try {
    await d.query('SELECT pg_terminate_backend(p) FROM unnest($1::int[]) AS p', [pids]);
  } finally {
    await d.end();
  }
}

const waitUntil = async (cond: () => Promise<boolean>, ms = 10_000) => {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (await cond()) return true;
    await new Promise((r) => setTimeout(r, 100));
  }
  return false;
};

describe('PgBouncer transaction pooling (S6-F3)', () => {
  it('a statement_timeout startup parameter is refused loudly (why packages/pg never sends one)', async () => {
    const c = new pg.Client({ connectionString: BOUNCER, statement_timeout: 5000 });
    await expect(c.connect()).rejects.toThrow(/unsupported startup parameter/i);
    await c.end().catch(() => undefined);
  });

  it('transactions keep one server connection, commit and roll back normally; SET LOCAL ends with them', async () => {
    const pool = createPool({ url: BOUNCER, name: 's6-test', max: 2 });
    try {
      const inside = await withTx(pool, async (c) => {
        const a = await pid(c);
        await c.query("SELECT 'stmt'");
        const b = await pid(c);
        const t = (await c.query("SELECT current_setting('statement_timeout') AS t")).rows[0].t;
        return { a, b, t };
      }, { statementTimeoutMs: 1234 });
      expect(inside.a).toBe(inside.b);
      expect(inside.t).toBe('1234ms');
      expect((await pool.query("SELECT current_setting('statement_timeout') AS t")).rows[0].t).not.toBe('1234ms');
      // rollback: a value written inside a rolled-back transaction is not visible (transaction-local config)
      await expect(withTx(pool, async (c) => {
        await c.query("SELECT set_config('ep.probe', 'x', true)");
        throw new Error('abort');
      })).rejects.toThrow('abort');
      expect((await pool.query("SELECT coalesce(current_setting('ep.probe', true), '') AS v")).rows[0].v).toBe('');
      // the per-transaction statement timeout really cancels
      await expect(withTx(pool, (c) => c.query('SELECT pg_sleep(1)'), { statementTimeoutMs: 100 })).rejects.toThrow(/statement timeout/);
    } finally {
      await pool.end();
    }
  });

  it('200 concurrent client transactions share at most pool_size + reserve server connections', async () => {
    const pool = createPool({ url: BOUNCER, name: 's6-storm', max: 200, connectionTimeoutMillis: 10_000 });
    try {
      const pids = await Promise.all(Array.from({ length: 200 }, () => withTx(pool, async (c) => {
        await c.query('SELECT pg_sleep(0.02)');
        return pid(c);
      })));
      expect(pids).toHaveLength(200);
      const servers = new Set(pids).size;
      expect(servers).toBeLessThanOrEqual(20 + 5); // pool_size of eventpulse_test + reserve_pool_size
      const pools = await admin('SHOW POOLS');
      const p = pools.find((r) => r.database === 'eventpulse_test');
      expect(p).toBeDefined();
    } finally {
      await pool.end();
    }
  });

  it('named (protocol-level) prepared statements work with max_prepared_statements > 0, break with 0', async () => {
    const run = async () => {
      const pool = createPool({ url: BOUNCER, name: 's6-prep', max: 8 });
      try {
        // many clients, interleaved, the same statement name: each needs it prepared on whatever server it gets
        await Promise.all(Array.from({ length: 40 }, async (_, i) => {
          const r = await pool.query({ name: 'ep_probe', text: 'SELECT $1::int + 1 AS v', values: [i] });
          expect(r.rows[0].v).toBe(i + 1);
          await pool.query('SELECT pg_sleep(0.005)');
        }));
      } finally {
        await pool.end();
      }
    };
    await run();
    await admin('SET max_prepared_statements = 0');
    try {
      await expect(run()).rejects.toThrow(/prepared statement "ep_probe" (does not exist|already exists)/);
    } finally {
      await admin('SET max_prepared_statements = 200');
      await admin('RECONNECT eventpulse_test'); // drop server connections that kept statements from the run without tracking
    }
  });

  it('a session SET leaks to the next client of the same server connection; SET LOCAL does not', async () => {
    let leaked = false;
    for (let attempt = 0; attempt < 20 && !leaked; attempt++) {
      const a = await client(BOUNCER);
      const pa = await pid(a);
      await a.query("SET application_name = 'leaked-by-a'"); // the hazard, on purpose
      await a.end();
      const b = await client(BOUNCER, { application_name: 'client-b' });
      try {
        if ((await pid(b)) !== pa) continue; // another server connection: try again (PgBouncer reuses LIFO)
        const seen = (await b.query("SELECT current_setting('application_name') AS v")).rows[0].v;
        // PgBouncer re-applies the client's own application_name (a tracked parameter) ...
        expect(seen).toBe('client-b');
        await b.query("SET search_path = pg_catalog, public"); // ... but not other session settings
        leaked = true;
      } finally {
        await b.end();
      }
    }
    expect(leaked).toBe(true);
    // the untracked setting set by b is still there for the next client of that server connection
    let observed = false;
    for (let attempt = 0; attempt < 20 && !observed; attempt++) {
      const c = await client(BOUNCER);
      try {
        const sp = (await c.query("SELECT current_setting('search_path') AS v")).rows[0].v as string;
        if (sp.startsWith('pg_catalog')) {
          observed = true;
          await c.query('RESET search_path'); // clean up the server connection
        }
      } finally {
        await c.end();
      }
    }
    expect(observed).toBe(true);
    // SET LOCAL never leaks
    const pool = createPool({ url: BOUNCER, name: 's6-local', max: 1 });
    try {
      await withTx(pool, (c) => c.query("SET LOCAL search_path = pg_catalog"));
      expect((await pool.query("SELECT current_setting('search_path') AS v")).rows[0].v).not.toMatch(/^pg_catalog$/);
    } finally {
      await pool.end();
    }
  });

  it('a session advisory lock taken through the transaction pool is not owned by the client (why the session pool exists)', async () => {
    const KEY = 6_000_001;
    await terminate(await lockHolders(KEY));
    const a = await client(BOUNCER);
    const b = await client(BOUNCER);
    try {
      expect((await a.query('SELECT pg_try_advisory_lock($1) AS ok', [KEY])).rows[0].ok).toBe(true);
      // the lock now sits on a server connection PgBouncer gave back to the pool; it outlives client a ...
      await a.end();
      const holders = await lockHolders(KEY);
      expect(holders).toHaveLength(1);
      // ... and whichever client next gets that server connection "holds" it too: two leaders
      let doubled = false;
      for (let i = 0; i < 20 && !doubled; i++) {
        if ((await pid(b)) === holders[0]) doubled = (await b.query('SELECT pg_try_advisory_lock($1) AS ok', [KEY])).rows[0].ok === true;
      }
      expect(doubled).toBe(true);
    } finally {
      await b.end().catch(() => undefined);
      await terminate(await lockHolders(KEY)); // the leaked lock: only killing the server connection frees it
    }
    expect(await lockHolders(KEY)).toEqual([]);
  });

  it('through the session pool the lock belongs to the client, and is released when the client goes away (DISCARD ALL)', async () => {
    const KEY = 6_000_002;
    await terminate(await lockHolders(KEY));
    const pool = createPool({ url: SESSION, name: 's6-leader', kind: 'session', max: 2 });
    const a = await pool.connect();
    const b = await pool.connect();
    try {
      expect((await a.query('SELECT pg_try_advisory_lock($1) AS ok', [KEY])).rows[0].ok).toBe(true);
      expect((await b.query('SELECT pg_try_advisory_lock($1) AS ok', [KEY])).rows[0].ok).toBe(false);
      a.release(true); // the leader's client goes away (a crash): PgBouncer runs DISCARD ALL on its server connection
      expect(await waitUntil(async () => (await b.query('SELECT pg_try_advisory_lock($1) AS ok', [KEY])).rows[0].ok === true)).toBe(true);
    } finally {
      await b.query('SELECT pg_advisory_unlock_all()').catch(() => undefined);
      b.release(true);
      await pool.end();
    }
    expect(await lockHolders(KEY)).toEqual([]);
  });

  it('LISTEN on the session pool receives a NOTIFY committed through the transaction pool', async () => {
    const listener = await client(SESSION);
    const pool = createPool({ url: BOUNCER, name: 's6-notify', max: 2 });
    try {
      const got = new Promise<string>((res) => listener.on('notification', (n) => res(n.payload ?? '')));
      await listener.query('LISTEN ep_s6_probe');
      await withTx(pool, (c) => c.query("SELECT pg_notify('ep_s6_probe', 'hello')"));
      expect(await Promise.race([got, new Promise((r) => setTimeout(() => r('timeout'), 5_000))])).toBe('hello');
    } finally {
      await pool.end();
      await listener.end();
    }
  });

  it('a client idle inside a transaction is disconnected after idle_transaction_timeout (it pinned a server connection)', async () => {
    await admin('SET idle_transaction_timeout = 1');
    const c = await client(BOUNCER);
    const errors: Error[] = [];
    c.on('error', (e) => errors.push(e));
    try {
      await c.query('BEGIN');
      await new Promise((r) => setTimeout(r, 2_500));
      await expect(c.query('SELECT 1')).rejects.toThrow();
    } finally {
      await admin('SET idle_transaction_timeout = 30');
      await c.end().catch(() => undefined);
    }
  });
});
