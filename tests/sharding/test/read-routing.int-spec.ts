// Stage 6 (step 2b, S6-F2): the ReadRouter (packages/pg) against the real core pair and the TEST database. The
// end-to-end scenarios through admin-api and ingest-api (read-your-writes, the cache populate race, new API keys)
// are in tests/correctness/test/read-routing.e2e-spec.ts. Lag is induced by pausing replay on the replica.

import pg from 'pg';
import { createPool, createReplicaReads } from '@eventpulse/pg';
import { Registry } from '@prometheus-io/client';

const user = process.env.POSTGRES_USER;
const pass = process.env.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD missing (infra/compose/.env)');
const cred = `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
const NODE_PORT: Record<string, number> = { postgres: 5434, 'postgres-replica': 5436 };
const PRIMARY = `postgres://${cred}@localhost:6432/eventpulse_test`;
const REPLICA = `postgres://${cred}@localhost:6432/eventpulse_test_ro`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

let replicaDirect = '';
async function one<T = any>(url: string, sql: string, params: unknown[] = []): Promise<T> {
  const c = new pg.Client({ connectionString: url });
  await c.connect();
  try {
    return (await c.query(sql, params)).rows[0] as T;
  } finally {
    await c.end();
  }
}

beforeAll(async () => {
  const { node } = await one<{ node: string }>(`postgres://${cred}@localhost:5437/directory`, "SELECT node FROM core_primary WHERE cluster = 'core'");
  replicaDirect = `postgres://${cred}@localhost:${NODE_PORT[node === 'postgres' ? 'postgres-replica' : 'postgres']}/eventpulse_test`;
  await one(replicaDirect, 'SELECT pg_wal_replay_resume()');
});
afterAll(async () => {
  await one(replicaDirect, 'SELECT pg_wal_replay_resume()').catch(() => undefined);
});

const SQL = 'SELECT writer, extract(epoch FROM ts)::float8 AS v FROM replication_heartbeat WHERE id = 1';

function reads(maxLagMs: number, replicaUrl = REPLICA) {
  const primary = createPool({ url: PRIMARY, name: 's6-router', max: 2 });
  const r = createReplicaReads({ service: 's6-router', primary, config: { replicaUrl, maxLagMs, probeMs: 200 }, registry: new Registry() });
  r.start();
  return { r, primary, close: async () => { await r.stop(); await primary.end(); } };
}
const write = async (tag: string) => one<{ v: number }>(PRIMARY, 'UPDATE replication_heartbeat SET writer = $1, ts = clock_timestamp() WHERE id = 1 RETURNING extract(epoch FROM ts)::float8 AS v', [tag]);

describe('ReadRouter against the core replica (S6-F2)', () => {
  it('[G26.lag-and-min-version] under lag: tolerant reads see the stale row while lag <= the limit, the primary above it; min version forces the primary', async () => {
    const lenient = reads(60_000);
    const strict = reads(1_500);
    try {
      await write('router-before');
      await sleep(600); // replicated, both probes have a reading
      await one(replicaDirect, 'SELECT pg_wal_replay_pause()');
      try {
        const fresh = await write('router-after');
        await sleep(300);
        // lag below the lenient limit: the replica answers, with the OLD row (what tolerant means)
        const stale = await lenient.r.router.read(SQL, [], { route: 'test.stale', class: 'tolerant' });
        expect(stale.source).toBe('replica');
        expect(stale.rows[0].writer).toBe('router-before');
        // the same read requiring the version the caller knows (its own write): the primary
        const pinned = await lenient.r.router.read(SQL, [], { route: 'test.pinned', class: 'tolerant', minVersion: Math.floor(fresh.v * 1000), versionOf: (row: any) => Math.floor(row.v * 1000) });
        expect(pinned).toMatchObject({ source: 'primary', reason: 'min_version' });
        expect(pinned.rows[0].writer).toBe('router-after');
        // primary class: always the new row
        expect((await lenient.r.router.read(SQL, [], { route: 'test.primary', class: 'primary' })).rows[0].writer).toBe('router-after');
        // the strict router: once the probe sees more than 1.5 s, tolerant reads go to the primary (reason lag)
        const t0 = Date.now();
        let r = await strict.r.router.read(SQL, [], { route: 'test.strict', class: 'tolerant' });
        while (r.reason !== 'lag' && Date.now() - t0 < 6_000) {
          await sleep(200);
          r = await strict.r.router.read(SQL, [], { route: 'test.strict', class: 'tolerant' });
        }
        expect(r).toMatchObject({ source: 'primary', reason: 'lag' });
        expect(r.rows[0].writer).toBe('router-after');
      } finally {
        await one(replicaDirect, 'SELECT pg_wal_replay_resume()');
      }
      // caught up: the strict router reads the replica again
      const t1 = Date.now();
      let back = await strict.r.router.read(SQL, [], { route: 'test.strict', class: 'tolerant' });
      while (back.source !== 'replica' && Date.now() - t1 < 6_000) {
        await sleep(200);
        back = await strict.r.router.read(SQL, [], { route: 'test.strict', class: 'tolerant' });
      }
      expect(back.source).toBe('replica');
      expect(back.rows[0].writer).toBe('router-after');
    } finally {
      await lenient.close();
      await strict.close();
    }
  });

  it('[G26.replica-down] a replica that cannot be reached: probe_down, every tolerant read on the primary', async () => {
    const broken = reads(60_000, `postgres://${cred}@localhost:6432/no_such_db_ro`);
    try {
      await sleep(500);
      const r = await broken.r.router.read(SQL, [], { route: 'test.broken', class: 'tolerant' });
      expect(r).toMatchObject({ source: 'primary', reason: 'probe_down' });
    } finally {
      await broken.close();
    }
  });
});
