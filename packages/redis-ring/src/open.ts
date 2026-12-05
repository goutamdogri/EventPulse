// Opening a ring and following its membership (Stage 6, steps 5a and 5b).
//
// Sources (RING_SOURCE):
//   directory   pg-directory ring_membership (step 5b, the default when a directory URL is configured): changed with
//               shard-migrator ring, which also publishes config.changed kind=ring
//   file        the rings file (.run/redis-rings.json, step 5a): no Postgres needed
//
// openRing() builds the ring from the rings file at once (synchronously: callers are constructors), then, with the
// directory source, ADOPTS the directory's membership on its first successful read (whatever its epoch: the file is
// only a bootstrap) and follows the directory from there. Directory down at start: the ring routes with the file's
// membership and the poll keeps trying.
//
// Following: a poll every RING_POLL_MS compares the source's version (file stat / the ring epochs) and applies a
// newer membership (atomic swap + reshard window); config.changed kind=ring calls poll(true) at once (the fast path),
// so the poll is only the safety net for a lost event. A bad source (unreadable, invalid, a node without an address)
// is logged and the ring keeps routing with what it has. The poll also refreshes ep_ring_drain_keys_remaining.
import type { Registry } from '@prometheus-io/client';
import type { Membership } from '@eventpulse/hashring';
import type { RedisConfig, RedisMetrics, RedisProfile } from '@eventpulse/redis';
import { ringMetricsFor } from './metrics.js';
import { RingConfigError, RingRedis } from './ring-redis.js';
import type { RingRedisOptions } from './ring-redis.js';
import { DEFAULT_RINGS_FILE, ensureRingsFile, fileVersion, nodeConfigResolver, readRingsFile } from './rings-file.js';
import type { RingsEnvConfig, RingsFile } from './rings-file.js';

/** Where memberships come from. version() is cheap and changes whenever load() would return something else. */
export interface RingSource {
  readonly name: string;
  version(): Promise<string | null>;
  load(): Promise<RingsFile>;
}

export function fileRingSource(path: string): RingSource {
  return { name: `file ${path}`, version: async () => fileVersion(path), load: async () => readRingsFile(path) };
}

/** What the directory source needs (packages/shard-router DirectoryStore has it). */
export interface RingDirectory {
  rings(): Promise<{ ringId: string; membership: unknown; addresses: Record<string, string> }[]>;
  ringsVersion(): Promise<string>;
}

export function directoryRingSource(d: RingDirectory): RingSource {
  return {
    name: 'directory',
    version: () => d.ringsVersion(),
    load: async () => {
      const rows = await d.rings();
      const f: RingsFile = { addresses: {}, rings: {} };
      for (const r of rows) {
        Object.assign(f.addresses, r.addresses);
        f.rings[r.ringId] = r.membership as Membership;
      }
      return f;
    },
  };
}

export interface OpenRingOptions {
  ringId: string;
  config: RingsEnvConfig;
  /** The use's connection settings (timeouts); each node's URL replaces the address. */
  base: RedisConfig;
  profile: RedisProfile;
  clientName: string;
  registry?: Registry;
  redisMetrics?: RedisMetrics;
  log?: (line: string) => void;
  createClient?: RingRedisOptions['createClient'];
  /** Connect the nodes now (default) or on first use. */
  eager?: boolean;
  /** The directory (RING_SOURCE=directory): followed instead of the file once read. */
  directory?: RingDirectory;
}

export class RingFollower {
  private timer?: NodeJS.Timeout;
  private version: string | null;
  private lastError?: string;
  /** false until the authoritative source was read once (its membership is then adopted). */
  private adopted: boolean;

  constructor(
    readonly ring: RingRedis,
    readonly source: RingSource,
    private readonly pollMs: number,
    private readonly holder: { file: RingsFile },
    private readonly log?: (line: string) => void,
    opts: { adopted?: boolean; version?: string | null } = {},
  ) {
    this.adopted = opts.adopted ?? true;
    this.version = opts.version ?? null;
  }

  start(): this {
    if (!this.timer) {
      this.timer = setInterval(() => void this.poll(), this.pollMs);
      this.timer.unref?.();
    }
    if (!this.adopted) void this.poll(true);
    return this;
  }

  stop(): void {
    clearInterval(this.timer);
    this.timer = undefined;
  }

  /** Check the source now (force: even if its version did not move): apply a newer membership. */
  async poll(force = false): Promise<string> {
    let result = 'unchanged';
    try {
      const v = await this.source.version();
      if (force || !this.adopted || v !== this.version) {
        const f = await this.source.load();
        const m = f.rings[this.ring.name];
        if (!m) throw new RingConfigError(`no ring "${this.ring.name}" in ${this.source.name}`);
        this.holder.file = { addresses: { ...this.holder.file.addresses, ...f.addresses }, rings: f.rings }; // addresses first
        result = await this.ring.applyMembershipWhenReady(m, 2_000, { adopt: !this.adopted });
        if (!this.adopted) this.log?.(`[ring ${this.ring.name}] following ${this.source.name} (epoch ${this.ring.epoch})`);
        this.adopted = true;
        this.version = v;
        this.lastError = undefined;
      }
    } catch (e) {
      const msg = (e as Error).message;
      if (msg !== this.lastError) this.log?.(`[ring ${this.ring.name}] membership from ${this.source.name} not applied (${msg}); routing with epoch ${this.ring.epoch}`);
      this.lastError = msg;
      result = 'error';
    }
    if (this.ring.drainingNodes().length > 0) await this.ring.refreshDrainGauge();
    return result;
  }

  status(): { source: string; pollMs: number; adopted: boolean; lastError?: string } {
    return { source: this.source.name, pollMs: this.pollMs, adopted: this.adopted, lastError: this.lastError };
  }
}

/** The ring `ringId`, bootstrapped from the rings file, following the configured source. */
export function openRing(o: OpenRingOptions): RingFollower {
  if (o.config.file === DEFAULT_RINGS_FILE) ensureRingsFile(o.config.file);
  const holder = { file: readRingsFile(o.config.file) };
  const m = holder.file.rings[o.ringId];
  if (!m) throw new RingConfigError(`no ring "${o.ringId}" in ${o.config.file}`);
  const ring = new RingRedis({
    ringId: o.ringId,
    membership: m,
    nodeConfig: nodeConfigResolver(o.base, o.config, () => holder.file.addresses),
    profile: o.profile,
    clientName: o.clientName,
    strategy: o.config.strategy,
    dualReadWindowMs: o.config.windowMs,
    metrics: o.registry ? ringMetricsFor(o.registry) : undefined,
    redisMetrics: o.redisMetrics,
    createClient: o.createClient,
    eager: o.eager,
    log: o.log,
  });
  const fromDirectory = o.config.source === 'directory' && !!o.directory;
  if (o.config.source === 'directory' && !o.directory) o.log?.(`[ring ${o.ringId}] RING_SOURCE=directory but no directory URL: following the rings file`);
  const source = fromDirectory ? directoryRingSource(o.directory!) : fileRingSource(o.config.file);
  return new RingFollower(ring, source, o.config.pollMs, holder, o.log, fromDirectory ? { adopted: false } : { adopted: true, version: fileVersion(o.config.file) }).start();
}
