// Stage 6 (step 2a, S6-F2): the core read replica and replication lag as a first-class metric, against the running
// pair ("postgres" primary, "postgres-replica" standby: scripts/pg-failover.sh status) and the TEST database.
//
// Lag is induced by pausing WAL replay on the replica (pg_wal_replay_pause), which stalls the whole standby (dev and
// test databases) for a few seconds; replay is always resumed. Writes go only to replication_heartbeat (the test
// database's table inventory is checked elsewhere).

import pg from 'pg';
import { LagMetrics, ReplicaLagProbe, createPool } from '@eventpulse/pg';
import { Registry } from '@prometheus-io/client';

const user = process.env.POSTGRES_USER;
const pass = process.env.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD missing (infra/compose/.env)');
const cred = `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
const NODE_PORT: Record<string, number> = { postgres: 5434, 'postgres-replica': 5436 };
const DIRECTORY = `postgres://${cred}@localhost:5437/directory`;
const PRIMARY_VIA_BOUNCER = `postgres://${cred}@localhost:6432/eventpulse_test`;
const REPLICA_VIA_BOUNCER = `postgres://${cred}@localhost:6432/eventpulse_test_ro`;
const PROM = process.env.PROMETHEUS_URL ?? 'http://localhost:9090';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function one<T = Record<string, unknown>>(url: string, sql: string, params: unknown[] = []): Promise<T> {
  const c = new pg.Client({ connectionString: url });
  await c.connect();
  try {
    return (await c.query(sql, params)).rows[0] as T;
  } finally {
    await c.end();
  }
}

async function promScalar(expr: string): Promise<number | null> {
  const r = await fetch(`${PROM}/api/v1/query?query=${encodeURIComponent(expr)}`);
  const j = (await r.json()) as { data: { result: { value: [number, string] }[] } };
  return j.data.result.length ? Number(j.data.result[0].value[1]) : null;
}

async function waitFor<T>(what: string, fn: () => Promise<T | null | undefined | false>, ms = 30_000): Promise<T> {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() > end) throw new Error(`timeout waiting for ${what}`);
    await sleep(250);
  }
}

let primaryNode: string;
let replicaNode: string;
let replicaDirect: string;
let primaryDirect: string;

beforeAll(async () => {
  primaryNode = (await one<{ node: string }>(DIRECTORY, "SELECT node FROM core_primary WHERE cluster = 'core'")).node;
  replicaNode = primaryNode === 'postgres' ? 'postgres-replica' : 'postgres';
  primaryDirect = `postgres://${cred}@localhost:${NODE_PORT[primaryNode]}/eventpulse_test`;
  replicaDirect = `postgres://${cred}@localhost:${NODE_PORT[replicaNode]}/eventpulse_test`;
  const r = await one<{ in_recovery: boolean }>(replicaDirect, 'SELECT pg_is_in_recovery() AS in_recovery');
  if (!r.in_recovery) throw new Error(`${replicaNode} is not a standby: run scripts/pg-failover.sh status / rebuild-replica`);
});

afterAll(async () => {
  await one(replicaDirect, 'SELECT pg_wal_replay_resume()').catch(() => undefined);
});

async function writeHeartbeat(tag: string): Promise<string> {
  return (await one<{ ts: string }>(PRIMARY_VIA_BOUNCER, "UPDATE replication_heartbeat SET ts = clock_timestamp(), writer = $1 WHERE id = 1 RETURNING ts::text AS ts", [tag])).ts;
}
const replicaHas = async (ts: string) => (await one<{ ok: boolean }>(replicaDirect, 'SELECT ts >= $1::timestamptz AS ok FROM replication_heartbeat', [ts])).ok;

describe('core read replica (S6-F2)', () => {
  it('streams from the primary through its slot; PgBouncer <db>_ro reaches the standby', async () => {
    const rep = await one<{ n: string; slot: string | null }>(primaryDirect,
      "SELECT count(*)::text AS n, max(slot_name) AS slot FROM pg_stat_replication s LEFT JOIN pg_replication_slots r ON r.active_pid = s.pid WHERE s.application_name = $1 AND s.state = 'streaming'", [replicaNode]);
    expect(rep.n).toBe('1');
    expect(rep.slot).toBe(`ep_${replicaNode.replace(/-/g, '_')}`);
    expect((await one<{ r: boolean }>(REPLICA_VIA_BOUNCER, 'SELECT pg_is_in_recovery() AS r')).r).toBe(true);
    expect((await one<{ r: boolean }>(PRIMARY_VIA_BOUNCER, 'SELECT pg_is_in_recovery() AS r')).r).toBe(false);
  });

  it('a write committed on the primary appears on the replica', async () => {
    const ts = await writeHeartbeat('replica-int');
    await waitFor('the write on the replica', () => replicaHas(ts), 5_000);
  });

  it('the replica cannot be written to', async () => {
    await expect(one(REPLICA_VIA_BOUNCER, "UPDATE replication_heartbeat SET writer = 'x' WHERE id = 1")).rejects.toThrow(/read-only transaction/);
  });

  it('paused replay: the replica falls behind; the app probe, the exporter and the Prometheus lag rule all show it; resume catches up', async () => {
    const registry = new Registry();
    const pool = createPool({ url: REPLICA_VIA_BOUNCER, name: 's6-lag-probe', max: 1 });
    const probe = new ReplicaLagProbe(pool, 'replica-int', 250, new LagMetrics(registry));
    try {
      await writeHeartbeat('before-pause');
      await probe.once();
      const healthy = probe.current.lagS!;
      expect(probe.current.ok).toBe(true);
      expect(healthy).toBeLessThan(2);

      await one(replicaDirect, 'SELECT pg_wal_replay_pause()');
      const pausedAt = Date.now();
      let last = '';
      const writer = setInterval(() => void writeHeartbeat('during-pause').then((t) => (last = t)).catch(() => undefined), 200);
      try {
        await sleep(6_000);
        // the app-side probe: staleness grows with the pause (heartbeat writes keep coming on the primary)
        await probe.once();
        expect(probe.current.ok).toBe(true);
        expect(probe.current.lagS!).toBeGreaterThan(5);
        expect(await registry.metrics()).toMatch(/ep_pg_replica_observed_lag_seconds\{service="replica-int"\} [5-9]/);
        // bytes behind on the primary (built-in collector source)
        const bytes = await one<{ b: string }>(primaryDirect, 'SELECT max(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn))::text AS b FROM pg_stat_replication WHERE application_name = $1', [replicaNode]);
        expect(Number(bytes.b)).toBeGreaterThan(0);
        // Prometheus: bytes behind (WAL is cluster-wide, so the test database's writes count) through the exporter
        // and the recording rule (scrape 1 s, rule evaluation 5 s). The SECONDS rule (ep:pg_replica_lag_seconds)
        // reads the heartbeat of the DEV database, which this test does not write; promtool tests cover it
        // (infra/compose/prometheus/tests/stage-6.test.yml) and the dev pipeline shows it live.
        const bytesBehind = await waitFor('ep:pg_replica_lag_bytes > 0 in Prometheus', async () => {
          const v = await promScalar('max(ep:pg_replica_lag_bytes)');
          return v !== null && v > 0 ? v : null;
        }, 30_000);
        expect(bytesBehind).toBeGreaterThan(0);
      } finally {
        clearInterval(writer);
        await one(replicaDirect, 'SELECT pg_wal_replay_resume()');
      }
      await waitFor('the replica catching up', () => replicaHas(last), 10_000);
      await probe.once();
      expect(probe.current.lagS!).toBeLessThan(2);
      expect(Date.now() - pausedAt).toBeGreaterThan(6_000);
    } finally {
      await pool.end();
    }
  });

  it('the probe refuses a primary behind the replica URL (what it sees right after a failover)', async () => {
    const pool = createPool({ url: PRIMARY_VIA_BOUNCER, name: 's6-lag-probe-wrong', max: 1 });
    const probe = new ReplicaLagProbe(pool, 'replica-int', 250);
    try {
      await probe.once();
      expect(probe.current).toMatchObject({ ok: false, error: 'the replica URL reaches a primary' });
    } finally {
      await pool.end();
    }
  });
});
