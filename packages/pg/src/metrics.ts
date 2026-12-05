// Client-side pool metrics (Stage 6, step 1). One gauge family per process, label `pool` = the pool's name, read
// from node-postgres at scrape time (no timers):
//
//   ep_pg_pool_clients{pool,state}   state = total | idle | waiting (waiting = callers queued for a client: the
//                                    pool is too small or a server connection is slow to come from PgBouncer)
//   ep_pg_pool_max{pool}             configured max

import { Gauge } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';
import type { Pool } from 'pg';

export class PgPoolMetrics {
  private readonly pools = new Map<string, Pool>();
  readonly clients: Gauge<'pool' | 'state'>;
  readonly max: Gauge<'pool'>;

  constructor(registry: Registry) {
    const pools = this.pools;
    this.clients = new Gauge({
      name: 'ep_pg_pool_clients',
      help: 'node-postgres pool clients by state (total | idle | waiting), per pool.',
      labelNames: ['pool', 'state'],
      registers: [registry],
      collect() {
        for (const [name, p] of pools) {
          this.set({ pool: name, state: 'total' }, p.totalCount);
          this.set({ pool: name, state: 'idle' }, p.idleCount);
          this.set({ pool: name, state: 'waiting' }, p.waitingCount);
        }
      },
    });
    this.max = new Gauge({
      name: 'ep_pg_pool_max',
      help: 'Configured max clients of a node-postgres pool.',
      labelNames: ['pool'],
      registers: [registry],
      collect() {
        for (const [name, p] of pools) this.set({ pool: name }, p.options.max ?? 10);
      },
    });
  }

  track(name: string, pool: Pool): Pool {
    this.pools.set(name, pool);
    return pool;
  }
}
