// Metrics of the Redis rings (Stage 6, step 5a). One set per registry, shared by every RingRedis of the process
// (ingest-api holds two rings: limiter and cache), told apart by the `ring` label.
//
//   ep_ring_lookups_total{ring,node}                    keys routed to each node (clientFor): the spread
//   ep_ring_epoch{ring}                                 the membership epoch this process routes with
//   ep_ring_reshard_window_active{ring}                 1 while the previous ring is kept (dual-read window)
//   ep_ring_membership_changes_total{ring,result}       applied | same | stale | conflict | invalid
//   ep_redis_shard_ops_total{ring,node,op}              reshard traffic: migrate_take | migrate_restore |
//                                                       fallback_read | invalidate | drain_move
//   ep_limiter_state_reset_total{ring,reason}           a moved tenant starts with a full bucket:
//                                                       moved_no_state (immediate) | migrate_error
//   ep_limiter_state_migrated_total{ring,result}        first touch of a moved tenant (dual-read, drain):
//                                                       migrated | present | absent | error
//   ep_ring_drain_keys_remaining{ring,node}             keys left on a draining node (DBSIZE)
//   ep_ring_ownership_ratio{ring,node}                  step 8: share of the hash space each node is written to
//                                                       (HashRing.ownership() of the write ring; 0 while draining)
import { Counter, Gauge } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

export class RingMetrics {
  readonly lookups: Counter<string>;
  readonly epoch: Gauge<string>;
  readonly windowActive: Gauge<string>;
  readonly membershipChanges: Counter<string>;
  readonly shardOps: Counter<string>;
  readonly stateReset: Counter<string>;
  readonly stateMigrated: Counter<string>;
  readonly drainRemaining: Gauge<string>;
  readonly ownership: Gauge<string>;

  constructor(registry: Registry) {
    const registers = [registry];
    this.lookups = new Counter({ name: 'ep_ring_lookups_total', help: 'Keys routed to each Redis ring node.', labelNames: ['ring', 'node'], registers });
    this.epoch = new Gauge({ name: 'ep_ring_epoch', help: 'Membership epoch this process routes with.', labelNames: ['ring'], registers });
    this.windowActive = new Gauge({ name: 'ep_ring_reshard_window_active', help: '1 while the previous ring is kept for a reshard window.', labelNames: ['ring'], registers });
    this.membershipChanges = new Counter({
      name: 'ep_ring_membership_changes_total',
      help: 'Memberships offered to the ring: applied, same (no change), stale (older epoch), conflict (same epoch, other fingerprint), invalid.',
      labelNames: ['ring', 'result'],
      registers,
    });
    this.shardOps = new Counter({ name: 'ep_redis_shard_ops_total', help: 'Reshard traffic sent to a ring node, by operation.', labelNames: ['ring', 'node', 'op'], registers });
    this.stateReset = new Counter({ name: 'ep_limiter_state_reset_total', help: 'Moved tenants whose limiter state was not carried to the new owner (a full bucket).', labelNames: ['ring', 'reason'], registers });
    this.stateMigrated = new Counter({ name: 'ep_limiter_state_migrated_total', help: 'First writes of a moved tenant: its state moved from the previous owner (migrated), already there (present), none to move (absent), or the move failed (error).', labelNames: ['ring', 'result'], registers });
    this.ownership = new Gauge({ name: 'ep_ring_ownership_ratio', help: 'Share of the 2^32 hash space each ring node owns for writes (sums to 1 per ring; 0 for a draining node).', labelNames: ['ring', 'node'], registers });
    this.drainRemaining = new Gauge({ name: 'ep_ring_drain_keys_remaining', help: 'Keys left on a draining ring node.', labelNames: ['ring', 'node'], registers });
  }
}

const byRegistry = new WeakMap<Registry, RingMetrics>();

/** The process's ring metrics on this registry (created once). */
export function ringMetricsFor(registry: Registry): RingMetrics {
  let m = byRegistry.get(registry);
  if (!m) byRegistry.set(registry, (m = new RingMetrics(registry)));
  return m;
}
