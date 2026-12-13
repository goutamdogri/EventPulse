// shard-migrator (Stage 6): the operator CLI of the data layer's placement.
//
// Step 5b: the shard directory (pg-directory) is the source of the ring memberships and the shard registry.
//   node src/cli.ts directory seed [--env dev|test]        register the compose shards (s1..s3 active, s4 spare) and
//                                                         the seed rings (infra/compose/redis/rings.json) if missing
//   node src/cli.ts shards show [--env dev|test]          registry, map epoch, tenants per shard
//
// Step 5c: tenant data on the shards.
//   node src/cli.ts bootstrap [--env dev|test]           directory seed + every existing tenant of the core database
//                                                         placed on s1 (its data is there) + every API key indexed
//   node src/cli.ts keys reconcile [--env dev|test] [--dry-run]   api_key_index vs the shards' api_keys: missing or
//                                                         stale index rows fixed (a revocation always wins), orphans
//                                                         older than 10 min removed; exit 2 when drift was found
//
// Step 5a, now on the directory (RING_SOURCE=directory, default; --source file = the rings file of step 5a):
//   node src/cli.ts ring show [--ring limiter]                         memberships, epochs, keys per node
//   node src/cli.ts ring add --ring limiter --node redis-rl-4 [--weight 1]
//   node src/cli.ts ring drain --ring limiter --node redis-rl-1 [--move] [--remove] [--settle-ms N] [--deadline-ms N]
//   node src/cli.ts ring move --ring limiter --node redis-rl-1           run the drain mover on a draining node
//   node src/cli.ts ring remove --ring limiter --node redis-rl-1 [--force]   refuses a node that still holds keys
//   node src/cli.ts ring activate --ring limiter --node redis-rl-1      undo a drain
//   node src/cli.ts ring reweight --ring limiter --node redis-rl-2 --weight 2
//   node src/cli.ts ring reset                                          back to the seed nodes (epoch + 1)
//
// Step 9 (S6-F9): rebalance plans (executed by the rebalancer of a running tenant-migrator, one leader):
//   node src/cli.ts rebalance add-shard --shard s4 [--batch 5] [--parallel 2] [--prefix rb_] [--plan-only]
//   node src/cli.ts rebalance drain-shard --shard s2 [...]          every tenant of s2 elsewhere; s2 retired when empty
//   node src/cli.ts rebalance rebalance [...]                       every tenant to its pin or ring position
//   node src/cli.ts rebalance show [--plan rb_...]                  open plans (or one), progress, migrations
//   node src/cli.ts rebalance start|pause|resume|abort --plan rb_... [--reason text]
//   node src/cli.ts rebalance wait --plan rb_... [--timeout-ms N]   until DONE / ABORTED (exit 1 on timeout / abort)
//
// Directory changes run in one directory transaction with the map epoch bump, an audit row (operator: --operator or
// $USER) and config.changed kind=ring | shard_map in the directory outbox: services apply them at once (the event)
// or within RING_POLL_MS / SHARD_MAP_POLL_MS (the poll). Directory: DIRECTORY_URL (DIRECTORY_URL_TEST with --env test)
// or PgBouncer localhost:6432/directory[_test] with POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env).
// Rollback of any ring change: the inverse change (add <-> remove, drain <-> activate); the epoch only goes up.
import { MembershipError, VersionedRing, membershipWarnings, nextMembership } from '@eventpulse/hashring';
import type { Membership, MembershipChange } from '@eventpulse/hashring';
import { ConfigChangedSerde, TOPIC_CONFIG_CHANGED } from '@eventpulse/outbox';
import { closeRedis, createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import type { Redis } from '@eventpulse/redis';
import { DEFAULT_RINGS_FILE, SEED_RINGS_FILE, drainNode, ensureRingsFile, nodeConfigResolver, readRingsFile, ringsConfigFromEnv, writeRingsFile } from '@eventpulse/redis-ring';
import type { RingsFile } from '@eventpulse/redis-ring';
import { RegistryClient } from '@eventpulse/schema';
import { createPool, withCredentials } from '@eventpulse/pg';
import { OPEN_PLAN_STATES, RebalanceStore, defaultShards, openDirectory, planProgress } from '@eventpulse/shard-router';
import type { PlanKind } from '@eventpulse/shard-router';
import type { DirectoryStore } from '@eventpulse/shard-router';

function arg(name: string): string | undefined {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 ? process.argv[i + 1] : undefined;
}
const flag = (name: string) => process.argv.includes(`--${name}`);
function need(name: string): string {
  const v = arg(name);
  if (!v) throw new Error(`--${name} is required`);
  return v;
}

const ringsEnv = ringsConfigFromEnv(process.env);
const menv = (arg('env') ?? 'dev') as 'dev' | 'test';
if (menv !== 'dev' && menv !== 'test') throw new Error('--env dev | test');
const source = (arg('source') ?? ringsEnv.source) as 'directory' | 'file';
const file = arg('file') ?? ringsEnv.file;
const operator = arg('operator') ?? process.env.USER ?? 'shard-migrator';
// Stage 7 (step 3b): what the directory seed registers, for deployments where PgBouncer and the ring nodes have other
// names than on the laptop. SHARD_DSN_HOST: host:port of PgBouncer in the shard DSNs (default localhost:6432, the
// compose host port; Kubernetes: pgbouncer.ep-data.svc:6432). RINGS_SEED_FILE: the seed rings file (default
// infra/compose/redis/rings.json; Kubernetes: the ConfigMap the ep-jobs chart renders, in-cluster addresses).
const shardDsnHost = process.env.SHARD_DSN_HOST || 'localhost:6432';
const ringsSeedFile = process.env.RINGS_SEED_FILE || SEED_RINGS_FILE;
const clients = new Map<string, Redis>();
let directory: DirectoryStore | undefined;

function directoryUrl(): string {
  const explicit = menv === 'test' ? process.env.DIRECTORY_URL_TEST : process.env.DIRECTORY_URL;
  if (explicit) return explicit;
  const user = process.env.POSTGRES_USER;
  const pass = process.env.POSTGRES_PASSWORD;
  if (!user || !pass) throw new Error('DIRECTORY_URL, or POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env), is needed for the directory');
  return `postgres://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${process.env.PG_HOST ?? 'localhost'}:6432/${menv === 'test' ? 'directory_test' : 'directory'}`;
}

async function dir(): Promise<DirectoryStore> {
  if (directory) return directory;
  const serde = new ConfigChangedSerde(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL ?? 'http://localhost:8081', timeoutMs: 3_000 }));
  await serde.init(); // the writer schema id: a change cannot be announced without it
  directory = openDirectory({ url: directoryUrl(), name: 'shard-migrator', max: 2, encode: (e) => serde.encode(e), topic: arg('topic') ?? TOPIC_CONFIG_CHANGED, queryTimeoutMs: 10_000 });
  return directory;
}

// ------------------------------------------------------------------------------------------------- ring storage
interface RingStore {
  name: string;
  read(): Promise<RingsFile>;
  write(ringId: string, m: Membership, f: RingsFile): Promise<void>;
}

const fileStore: RingStore = {
  name: `file ${file}`,
  read: async () => {
    if (file === DEFAULT_RINGS_FILE) ensureRingsFile(file);
    return readRingsFile(file);
  },
  write: async (ringId, m, f) => writeRingsFile(file, { ...f, rings: { ...f.rings, [ringId]: m } }),
};

const directoryStore: RingStore = {
  name: 'directory',
  read: async () => {
    const rows = await (await dir()).rings();
    const f: RingsFile = { addresses: {}, rings: {} };
    for (const r of rows) {
      Object.assign(f.addresses, r.addresses);
      f.rings[r.ringId] = r.membership as unknown as Membership;
    }
    return f;
  },
  write: async (ringId, m, f) => {
    const addresses = Object.fromEntries(m.nodes.map((n) => [n.id, f.addresses[n.id]]).filter(([, a]) => a));
    const r = await (await dir()).setRing(ringId, m as never, addresses, operator);
    console.log(`  directory map epoch ${r.epoch}; config.changed kind=ring published by the directory relay`);
  },
};

const store = source === 'file' ? fileStore : directoryStore;

function clientOf(f: RingsFile, node: string): Redis {
  let c = clients.get(node);
  if (!c) {
    const cfg = nodeConfigResolver({ ...redisConfigFromEnv({}), commandTimeoutMs: 5_000 }, ringsEnv, () => f.addresses)(node);
    c = createRedis(cfg, { profile: 'background', name: `shard-migrator-${node}` });
    c.on('error', () => undefined);
    clients.set(node, c);
  }
  return c;
}

async function keysOn(f: RingsFile, node: string): Promise<number | string> {
  try {
    return await clientOf(f, node).dbsize();
  } catch (e) {
    return `unreachable (${(e as Error).message})`;
  }
}

async function change(f: RingsFile, ring: string, c: MembershipChange): Promise<RingsFile> {
  const m = f.rings[ring];
  if (!m) throw new Error(`no ring "${ring}" in ${store.name} (${Object.keys(f.rings).join(', ')})`);
  if (c.op === 'add' && !f.addresses[c.id]) {
    // a node new to this ring: its address from the seed file
    const seed = readRingsFile(ringsSeedFile);
    if (!seed.addresses[c.id]) throw new Error(`${c.id} has no address (seed ${ringsSeedFile})`);
    f = { ...f, addresses: { ...f.addresses, [c.id]: seed.addresses[c.id] } };
  }
  const next = nextMembership(m, c);
  for (const w of membershipWarnings(next)) console.warn(`warning: ${w}`);
  await store.write(ring, next, f);
  console.log(`ring ${ring}: epoch ${m.epoch} -> ${next.epoch} (${c.op} ${c.id}) in ${store.name}; services apply it at once (event) or within RING_POLL_MS (${ringsEnv.pollMs} ms)`);
  return { ...f, rings: { ...f.rings, [ring]: next } };
}

async function show(f: RingsFile, only?: string) {
  console.log(`source: ${store.name}`);
  for (const [name, m] of Object.entries(f.rings)) {
    if (only && name !== only) continue;
    const r = new VersionedRing(m);
    console.log(`\nring ${name}  epoch ${m.epoch}  fingerprint ${r.fingerprint.slice(0, 16)}  vnodes/weight ${m.vnodesPerWeight}`);
    const share = r.writeRing.nodeIds().length > 0 ? r.writeRing.ownership() : new Map<string, number>();
    for (const n of m.nodes) {
      console.log(`  ${n.id.padEnd(16)} ${n.state.padEnd(9)} weight ${n.weight}  owns ${((share.get(n.id) ?? 0) * 100).toFixed(1).padStart(5)} %  keys ${await keysOn(f, n.id)}  ${f.addresses[n.id]}`);
    }
  }
}

async function move(f: RingsFile, ring: string, node: string): Promise<number> {
  const m = f.rings[ring];
  const n = m?.nodes.find((x) => x.id === node);
  if (!n) throw new Error(`${node} is not on ring ${ring}`);
  if (n.state !== 'draining') throw new Error(`${node} is ${n.state}: drain it first`);
  const p = await drainNode({
    node,
    source: clientOf(f, node),
    ring: new VersionedRing(m),
    clientOf: (t) => clientOf(f, t),
    deadlineMs: Number(arg('deadline-ms') ?? 600_000),
    onProgress: (x) => console.log(`  pass ${x.pass}: moved ${x.moved}, already there ${x.present}, errors ${x.errors}, remaining ${x.remaining} keys  ${JSON.stringify(x.byTarget)}`),
  });
  console.log(p.remaining === 0 ? `${node} is empty` : `${node} still holds ${p.remaining} keys (deadline): not removed`);
  return p.remaining;
}

async function ringCommand(cmd: string | undefined) {
  if (cmd === 'reset') {
    // the seed's nodes with an epoch above the live one, so running services apply it like any change
    const seed = readRingsFile(ringsSeedFile);
    const live = await store.read().catch(() => ({ addresses: {}, rings: {} }) as RingsFile);
    for (const [name, m] of Object.entries(seed.rings)) {
      m.epoch = Math.max(m.epoch, (live.rings[name]?.epoch ?? 0) + 1);
      await store.write(name, m, seed);
    }
    console.log(`rings reset to the seed nodes in ${store.name} (${Object.entries(seed.rings).map(([n, m]) => `${n} epoch ${m.epoch}`).join(', ')})`);
    return;
  }
  let f = await store.read();
  if (cmd === 'show' || cmd === undefined) return show(f, arg('ring'));
  const ring = need('ring');
  const node = need('node');
  switch (cmd) {
    case 'add':
      await change(f, ring, { op: 'add', id: node, weight: Number(arg('weight') ?? 1) });
      break;
    case 'activate':
      await change(f, ring, { op: 'activate', id: node });
      break;
    case 'reweight':
      await change(f, ring, { op: 'reweight', id: node, weight: Number(need('weight')) });
      break;
    case 'remove': {
      const k = await keysOn(f, node);
      if (typeof k === 'number' && k > 0 && !flag('force')) throw new Error(`${node} still holds ${k} keys: drain it (ring drain --move) or pass --force (they are lost: full buckets / cold cache)`);
      await change(f, ring, { op: 'remove', id: node });
      break;
    }
    case 'move':
      await move(f, ring, node);
      break;
    case 'drain': {
      f = await change(f, ring, { op: 'drain', id: node });
      if (!flag('move')) break;
      // the mover must not run before every process routes writes away from the node
      const settle = Number(arg('settle-ms') ?? 2 * ringsEnv.pollMs + 1_000);
      console.log(`waiting ${settle} ms for every service to apply the drain ...`);
      await new Promise((r) => setTimeout(r, settle));
      const left = await move(f, ring, node);
      if (flag('remove') && left === 0) await change(await store.read(), ring, { op: 'remove', id: node });
      break;
    }
    default:
      throw new Error(`unknown command ring ${cmd}`);
  }
}

// ------------------------------------------------------------------------------------------ directory / shards
async function directorySeed() {
  const d = await dir();
  const have = new Set((await d.shards()).map((s) => s.shardId));
  for (const s of defaultShards(menv, shardDsnHost)) {
    if (have.has(s.shardId)) {
      console.log(`shard ${s.shardId}: registered`);
      continue;
    }
    const r = await d.registerShard(s, operator);
    console.log(`shard ${s.shardId}: registered as ${s.state} (map epoch ${r.epoch})`);
  }
  const rings = new Set((await d.rings()).map((r) => r.ringId));
  const seed = readRingsFile(ringsSeedFile);
  for (const [name, m] of Object.entries(seed.rings)) {
    if (rings.has(name)) {
      console.log(`ring ${name}: present`);
      continue;
    }
    const addresses = Object.fromEntries(m.nodes.map((n) => [n.id, seed.addresses[n.id]]));
    // the spare nodes' addresses too, so `ring add` finds them in the directory
    for (const [id, a] of Object.entries(seed.addresses)) if (id.startsWith(name === 'limiter' ? 'redis-rl-' : 'redis-cache-')) addresses[id] = a;
    const r = await d.setRing(name, m as never, addresses, operator);
    console.log(`ring ${name}: epoch ${m.epoch} stored (map epoch ${r.epoch})`);
  }
}

function credsUrl(): string {
  return directoryUrl(); // same Postgres credentials as every database of the compose deployment
}

/** Each shard of the registry with a pool (credentials of this tool's environment). */
async function shardPools() {
  const d = await dir();
  const shards = (await d.shards()).filter((s) => s.state !== 'retired');
  return shards.map((s) => ({ id: s.shardId, state: s.state, pool: createPool({ url: withCredentials(s.dsnTxn, credsUrl()), name: `shard-migrator:${s.shardId}`, max: 2, queryTimeoutMs: 30_000 }) }));
}

async function bootstrap() {
  await directorySeed();
  const d = await dir();
  const pools = await shardPools();
  try {
    const core = pools.find((p) => p.id === 's1');
    if (!core) throw new Error('no shard s1 (the core database) in the directory');
    const tenants = (await core.pool.query('SELECT tenant_id FROM tenants ORDER BY tenant_id')).rows.map((r) => r.tenant_id as string);
    const unplaced = await d.unplaced(tenants);
    if (unplaced.length > 0) {
      const r = await d.placeExisting(unplaced, 's1', operator);
      console.log(`placements: ${r.result ?? 0} existing tenants placed on s1 (map epoch ${r.epoch}); ${tenants.length - unplaced.length} were placed already`);
    } else console.log(`placements: all ${tenants.length} tenants of the core database are placed`);
    const keys = (await core.pool.query('SELECT key_hash, tenant_id, revoked_at FROM api_keys')).rows.map((r) => ({ keyHash: r.key_hash, tenantId: r.tenant_id, revokedAt: r.revoked_at }));
    console.log(`api_key_index: ${await d.keys.upsertMany(keys)} of ${keys.length} keys written`);
    console.log('new tenants are placed by the ring from now on; moving existing tenants is a rebalance (step 9)');
  } finally {
    await Promise.all(pools.map((p) => p.pool.end()));
  }
}

async function keysReconcile(): Promise<number> {
  const d = await dir();
  const pools = await shardPools();
  const dry = flag('dry-run');
  let drift = 0;
  try {
    const onShards = new Map<string, { tenantId: string; revokedAt: Date | null; createdAt: Date; shard: string }>();
    for (const p of pools) {
      for (const r of (await p.pool.query('SELECT key_hash, tenant_id, revoked_at, created_at FROM api_keys')).rows) onShards.set(r.key_hash, { tenantId: r.tenant_id, revokedAt: r.revoked_at, createdAt: r.created_at, shard: p.id });
    }
    const index = new Map((await d.keys.all()).map((r) => [r.keyHash, r]));
    const fix: { keyHash: string; tenantId: string; revokedAt: Date | null }[] = [];
    for (const [h, s] of onShards) {
      const i = index.get(h);
      if (!i) {
        console.log(`missing index row: ${h.slice(0, 12)}... (tenant ${s.tenantId}, ${s.shard})`);
        fix.push({ keyHash: h, tenantId: s.tenantId, revokedAt: s.revokedAt });
      } else if (i.tenantId !== s.tenantId) {
        console.log(`index points at the wrong tenant: ${h.slice(0, 12)}... ${i.tenantId} -> ${s.tenantId}`);
        fix.push({ keyHash: h, tenantId: s.tenantId, revokedAt: s.revokedAt ?? i.revokedAt });
      } else if (!!i.revokedAt !== !!s.revokedAt) {
        // a revocation wins on both sides: revoke = shard row and index; a half-done one is finished
        const at = s.revokedAt ?? i.revokedAt;
        console.log(`revocation half done: ${h.slice(0, 12)}... (tenant ${s.tenantId}): revoked on both`);
        fix.push({ keyHash: h, tenantId: s.tenantId, revokedAt: at });
        if (!s.revokedAt && !dry) await pools.find((p) => p.id === s.shard)!.pool.query('UPDATE api_keys SET revoked_at = $2 WHERE key_hash = $1 AND revoked_at IS NULL', [h, at]);
      }
    }
    drift += fix.length;
    if (!dry) await d.keys.upsertMany(fix);
    // a create that wrote the index and crashed before the shard row: the key never worked; removed after 10 min
    const old = new Set((await d.q<{ key_hash: string }>("SELECT key_hash FROM api_key_index WHERE created_at < now() - interval '10 minutes'")).map((r) => r.key_hash));
    for (const [h, i] of index) {
      if (onShards.has(h) || !old.has(h)) continue;
      console.log(`orphan index row: ${h.slice(0, 12)}... (tenant ${i.tenantId}): no key on any shard`);
      drift++;
      if (!dry) await d.keys.remove(h);
    }
    console.log(drift === 0 ? 'api_key_index consistent with the shards' : `${drift} drifted keys ${dry ? 'found (dry run)' : 'fixed'}`);
    return drift;
  } finally {
    await Promise.all(pools.map((p) => p.pool.end()));
  }
}

async function shardsShow() {
  const d = await dir();
  const [epoch, counts, shards] = await Promise.all([d.epoch(), d.counts(), d.shards()]);
  console.log(`directory (${menv}) map epoch ${epoch}`);
  for (const s of shards) {
    const c = counts[s.shardId] ?? { active: 0, migrating: 0, overrides: 0 };
    console.log(`  ${s.shardId.padEnd(4)} ${s.state.padEnd(9)} weight ${s.weight}  tenants ${c.active} (+${c.migrating} migrating, ${c.overrides} pinned)  ${s.dsnTxn}${s.dsnReplica ? `  replica ${s.dsnReplica}` : ''}`);
  }
}

// ------------------------------------------------------------------------------------------- step 9: rebalance
async function rebalanceCommand(cmd: string | undefined): Promise<void> {
  const plans = new RebalanceStore(await dir());
  const kinds: Record<string, PlanKind> = { 'add-shard': 'add_shard', 'drain-shard': 'drain_shard', rebalance: 'rebalance' };
  if (cmd && kinds[cmd]) {
    const kind = kinds[cmd];
    const { plan, outcome } = await plans.create({
      kind,
      shardId: kind === 'rebalance' ? undefined : need('shard'),
      batchSize: Number(arg('batch') ?? 5),
      maxParallel: Number(arg('parallel') ?? 2),
      tenantPrefix: arg('prefix') ?? null,
      createdBy: operator,
      start: !flag('plan-only'),
    });
    console.log(`plan ${plan.planId} (${plan.kind}${plan.shardId ? ` ${plan.shardId}` : ''}) ${plan.state}: ${outcome.moves.length} of ${outcome.considered} tenants move` +
      `${outcome.expectedFraction !== null ? ` (${((outcome.moves.length / Math.max(1, outcome.considered)) * 100).toFixed(1)} %, ring expects ${(outcome.expectedFraction * 100).toFixed(1)} %)` : ''}` +
      `; skipped ${outcome.skipped.pinned.length} pinned, ${outcome.skipped.migrating.length} migrating; batches of ${plan.batchSize}, ${plan.maxParallel} in parallel`);
    const byRoute = new Map<string, number>();
    for (const m of outcome.moves) byRoute.set(`${m.from} -> ${m.to}`, (byRoute.get(`${m.from} -> ${m.to}`) ?? 0) + 1);
    for (const [route, n] of byRoute) console.log(`  ${route}: ${n}`);
    if (plan.state === 'RUNNING') console.log('a running tenant-migrator (its rebalancer leader) executes it: shard-migrator rebalance show --plan ' + plan.planId);
    return;
  }
  if (cmd === 'show' || cmd === undefined) {
    const id = arg('plan');
    const list = id ? [await plans.get(id)] : await plans.list({ states: OPEN_PLAN_STATES });
    if (list.length === 0) console.log('no open rebalance plan (shard-migrator rebalance show --plan <id> for a finished one)');
    for (const p of list) {
      const ms = await plans.migrationsOf(p.planId);
      const prog = planProgress(ms, p.batchSize, p.maxParallel);
      console.log(`${p.planId} ${p.kind}${p.shardId ? ` ${p.shardId}` : ''} ${p.state}${p.pausedReason ? ` (${p.pausedReason})` : ''}: batch ${prog.batch + 1}/${prog.batches}, ${JSON.stringify(prog.counts)}`);
      console.log(`  totals ${JSON.stringify(p.totals)}`);
      if (id) for (const m of ms) console.log(`  ${m.migrationId} ${m.tenantId} ${m.sourceShard} -> ${m.targetShard} ${m.queued ? 'queued' : m.state}${m.error ? ` (${m.error.slice(0, 120)})` : ''}`);
    }
    return;
  }
  const id = need('plan');
  if (cmd === 'start') return void console.log(JSON.stringify(await plans.start(id)));
  if (cmd === 'pause') return void console.log(JSON.stringify(await plans.pause(id, arg('reason') ?? `operator ${operator}`)));
  if (cmd === 'resume') return void console.log(JSON.stringify(await plans.resume(id)));
  if (cmd === 'abort') {
    const r = await plans.abort(id, operator, arg('reason') ?? 'operator abort');
    return void console.log(`plan ${id} ABORTED: ${r.aborted} migrations aborted (their targets are cleaned by a worker), ${r.kept} already moved and kept`);
  }
  if (cmd === 'wait') {
    const deadline = Date.now() + Number(arg('timeout-ms') ?? 3_600_000);
    for (;;) {
      const p = await plans.get(id);
      if (p.state === 'DONE') return void console.log(`plan ${id} DONE ${JSON.stringify(p.totals)}`);
      if (p.state === 'ABORTED' || Date.now() > deadline) throw new Error(`plan ${id} is ${p.state}${p.pausedReason ? ` (${p.pausedReason})` : ''}`);
      await new Promise((r) => setTimeout(r, 1_000));
    }
  }
  throw new Error('usage: shard-migrator rebalance add-shard|drain-shard --shard sN | rebalance | show | start|pause|resume|abort|wait --plan rb_...');
}

async function main() {
  const [group, cmd] = process.argv.slice(2);
  if (group === 'ring') return ringCommand(cmd);
  if (group === 'directory' && cmd === 'seed') return directorySeed();
  if (group === 'shards' && (cmd === 'show' || cmd === undefined)) return shardsShow();
  if (group === 'bootstrap') return bootstrap();
  if (group === 'rebalance') return rebalanceCommand(cmd);
  if (group === 'keys' && cmd === 'reconcile') {
    if ((await keysReconcile()) > 0) process.exitCode = 2;
    return;
  }
  throw new Error('usage: shard-migrator ring <show|add|remove|drain|move|activate|reweight|reset> | directory seed | shards show | bootstrap | keys reconcile | rebalance <add-shard|drain-shard|rebalance|show|start|pause|resume|abort|wait>  [--env dev|test] [--source directory|file]');
}

main()
  .catch((e) => {
    console.error(e instanceof MembershipError ? `membership: ${e.message}` : (e as Error).message);
    process.exitCode = 1;
  })
  .finally(async () => {
    await Promise.all([...clients.values()].map((c) => closeRedis(c)));
    await directory?.o.pool.end().catch(() => undefined);
  });
