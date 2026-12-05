// shard-migrator (Stage 6). Step 5a: the `ring` commands, changing the Redis ring memberships in the rings file
// (.run/redis-rings.json; step 5b moves them to pg-directory). Every change writes epoch + 1 atomically; every
// service polls the file (RING_POLL_MS) and applies it (packages/redis-ring). Runbook: docs/runbooks/redis-add-node.md.
//
//   node src/cli.ts ring show [--ring limiter]                         memberships, epochs, keys per node
//   node src/cli.ts ring add --ring limiter --node redis-rl-4 [--weight 1]
//   node src/cli.ts ring drain --ring limiter --node redis-rl-1 [--move] [--remove] [--settle-ms N] [--deadline-ms N]
//   node src/cli.ts ring move --ring limiter --node redis-rl-1           run the drain mover on a draining node
//   node src/cli.ts ring remove --ring limiter --node redis-rl-1 [--force]   refuses a node that still holds keys
//   node src/cli.ts ring activate --ring limiter --node redis-rl-1      undo a drain
//   node src/cli.ts ring reweight --ring limiter --node redis-rl-2 --weight 2
//   node src/cli.ts ring reset                                          back to the seed (infra/compose/redis/rings.json)
//
// Options: --file (default REDIS_RINGS_FILE or .run/redis-rings.json); REDIS_RING_DB / REDIS_RING_ADDRESSES as the
// services read them. Rollback of any change: apply the inverse change (add <-> remove, drain <-> activate); the
// epoch only goes up.
import { MembershipError, VersionedRing, membershipWarnings, nextMembership } from '@eventpulse/hashring';
import type { MembershipChange } from '@eventpulse/hashring';
import { closeRedis, createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import type { Redis } from '@eventpulse/redis';
import { DEFAULT_RINGS_FILE, SEED_RINGS_FILE, drainNode, ensureRingsFile, nodeConfigResolver, readRingsFile, ringsConfigFromEnv, writeRingsFile } from '@eventpulse/redis-ring';
import type { RingsFile } from '@eventpulse/redis-ring';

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

const env = ringsConfigFromEnv(process.env);
const file = arg('file') ?? env.file;
const clients = new Map<string, Redis>();

function clientOf(f: RingsFile, node: string): Redis {
  let c = clients.get(node);
  if (!c) {
    const cfg = nodeConfigResolver({ ...redisConfigFromEnv({}), commandTimeoutMs: 5_000 }, env, () => f.addresses)(node);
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

function change(f: RingsFile, ring: string, c: MembershipChange): RingsFile {
  const m = f.rings[ring];
  if (!m) throw new Error(`no ring "${ring}" (${Object.keys(f.rings).join(', ')})`);
  if (c.op === 'add' && !f.addresses[c.id]) throw new Error(`${c.id} has no address in ${file}`);
  const next = nextMembership(m, c);
  for (const w of membershipWarnings(next)) console.warn(`warning: ${w}`);
  const out = { ...f, rings: { ...f.rings, [ring]: next } };
  writeRingsFile(file, out);
  console.log(`ring ${ring}: epoch ${m.epoch} -> ${next.epoch} (${c.op} ${c.id}); services apply it within RING_POLL_MS (${env.pollMs} ms)`);
  return out;
}

async function show(f: RingsFile, only?: string) {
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
  const r = new VersionedRing(m);
  const p = await drainNode({
    node,
    source: clientOf(f, node),
    ring: r,
    clientOf: (t) => clientOf(f, t),
    deadlineMs: Number(arg('deadline-ms') ?? 600_000),
    onProgress: (x) => console.log(`  pass ${x.pass}: moved ${x.moved}, already there ${x.present}, errors ${x.errors}, remaining ${x.remaining} keys  ${JSON.stringify(x.byTarget)}`),
  });
  console.log(p.remaining === 0 ? `${node} is empty` : `${node} still holds ${p.remaining} keys (deadline): not removed`);
  return p.remaining;
}

async function main() {
  const [group, cmd] = process.argv.slice(2);
  if (group !== 'ring') throw new Error('usage: shard-migrator ring <show|add|remove|drain|move|activate|reweight|reset> [options]');
  if (file === DEFAULT_RINGS_FILE) ensureRingsFile(file);
  if (cmd === 'reset') {
    // the seed's nodes with epoch above the live one, so running services apply it like any change
    const seed = readRingsFile(SEED_RINGS_FILE);
    const live = readRingsFile(file);
    for (const [name, m] of Object.entries(seed.rings)) m.epoch = Math.max(m.epoch, (live.rings[name]?.epoch ?? 0) + 1);
    writeRingsFile(file, seed);
    console.log(`${file} reset to the seed nodes (${Object.entries(seed.rings).map(([n, m]) => `${n} epoch ${m.epoch}`).join(', ')})`);
    return;
  }
  let f = readRingsFile(file);
  if (cmd === 'show' || cmd === undefined) return show(f, arg('ring'));
  const ring = need('ring');
  const node = need('node');
  switch (cmd) {
    case 'add':
      change(f, ring, { op: 'add', id: node, weight: Number(arg('weight') ?? 1) });
      break;
    case 'activate':
      change(f, ring, { op: 'activate', id: node });
      break;
    case 'reweight':
      change(f, ring, { op: 'reweight', id: node, weight: Number(need('weight')) });
      break;
    case 'remove': {
      const k = await keysOn(f, node);
      if (typeof k === 'number' && k > 0 && !flag('force')) throw new Error(`${node} still holds ${k} keys: drain it (ring drain --move) or pass --force (they are lost: full buckets / cold cache)`);
      change(f, ring, { op: 'remove', id: node });
      break;
    }
    case 'move':
      await move(f, ring, node);
      break;
    case 'drain': {
      f = change(f, ring, { op: 'drain', id: node });
      if (!flag('move')) break;
      // the mover must not run before every process routes writes away from the node
      const settle = Number(arg('settle-ms') ?? 2 * env.pollMs + 1_000);
      console.log(`waiting ${settle} ms for every service to apply the drain ...`);
      await new Promise((r) => setTimeout(r, settle));
      const left = await move(f, ring, node);
      if (flag('remove') && left === 0) change(readRingsFile(file), ring, { op: 'remove', id: node });
      break;
    }
    default:
      throw new Error(`unknown command ring ${cmd}`);
  }
}

main()
  .catch((e) => {
    console.error(e instanceof MembershipError ? `membership: ${e.message}` : (e as Error).message);
    process.exitCode = 1;
  })
  .finally(async () => {
    await Promise.all([...clients.values()].map((c) => closeRedis(c)));
  });
