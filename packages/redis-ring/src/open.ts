// Opening a ring from the rings file and following its changes (Stage 6, step 5a).
//
// openRing('limiter', ...) reads the file, builds the RingRedis and polls the file every RING_POLL_MS: a newer epoch
// is applied (atomic swap + reshard window), the same epoch is a no-op, an unreadable or invalid file is logged and
// the ring keeps routing with what it has (a bad edit never takes the limiter down). The poll also refreshes
// ep_ring_drain_keys_remaining for draining nodes.
//
// Step 5b adds config.changed kind=ring (from the directory outbox) as the fast path; the poll stays as the safety
// net for a lost invalidation, so membership skew between processes is bounded by RING_POLL_MS.
import type { Registry } from '@prometheus-io/client';
import type { RedisConfig, RedisMetrics, RedisProfile } from '@eventpulse/redis';
import { ringMetricsFor } from './metrics.js';
import { RingConfigError, RingRedis } from './ring-redis.js';
import type { RingRedisOptions } from './ring-redis.js';
import { DEFAULT_RINGS_FILE, ensureRingsFile, fileVersion, nodeConfigResolver, readRingsFile } from './rings-file.js';
import type { RingsEnvConfig, RingsFile } from './rings-file.js';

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
}

export class RingFollower {
  private timer?: NodeJS.Timeout;
  private version: string | null;
  private lastError?: string;

  constructor(
    readonly ring: RingRedis,
    private readonly file: string,
    private readonly pollMs: number,
    private readonly holder: { file: RingsFile },
    private readonly log?: (line: string) => void,
  ) {
    this.version = fileVersion(file);
  }

  start(): this {
    if (!this.timer) {
      this.timer = setInterval(() => void this.poll(), this.pollMs);
      this.timer.unref?.();
    }
    return this;
  }

  stop(): void {
    clearInterval(this.timer);
    this.timer = undefined;
  }

  /** Check the file now: apply a newer membership. Returns what happened (tests, /debug). */
  async poll(force = false): Promise<string> {
    let result = 'unchanged';
    const v = fileVersion(this.file);
    if (force || v !== this.version) {
      try {
        const f = readRingsFile(this.file);
        const m = f.rings[this.ring.name];
        if (!m) throw new RingConfigError(`no ring "${this.ring.name}" in ${this.file}`);
        this.holder.file = f; // addresses first: the new membership may name a node added with this edit
        result = await this.ring.applyMembershipWhenReady(m);
        this.version = v;
        this.lastError = undefined;
      } catch (e) {
        const msg = (e as Error).message;
        if (msg !== this.lastError) this.log?.(`[ring ${this.ring.name}] membership file not applied (${msg}); routing with epoch ${this.ring.epoch}`);
        this.lastError = msg;
        result = 'error';
      }
    }
    if (this.ring.drainingNodes().length > 0) await this.ring.refreshDrainGauge();
    return result;
  }

  status(): { file: string; pollMs: number; lastError?: string } {
    return { file: this.file, pollMs: this.pollMs, lastError: this.lastError };
  }
}

/** The ring `ringId` from the rings file, following the file. Throws when the file or the ring is missing. */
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
  return new RingFollower(ring, o.config.file, o.config.pollMs, holder, o.log).start();
}
