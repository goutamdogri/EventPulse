// Read routing by endpoint class (Stage 6, step 2b, S6-F2).
//
// Every read through a ReadRouter names its call site (`route`) and its class:
//
//   primary    always the primary: read-your-writes, control paths, anything that must match a write just made
//   tolerant   the replica when it is fresh enough, else the primary. "Fresh enough", in order:
//                1. a replica is configured                                  else primary, reason no_replica
//                2. the lag probe has a recent good reading                  else primary, reason probe_down
//                3. its lag <= maxLagMs (REPLICA_MAX_LAG_MS)                 else primary, reason lag
//              then the replica answers, and the answer is checked:
//                4. the query failed on the replica (conflict cancel, down)  -> primary, reason replica_error
//                5. no row and primaryOnEmpty (a lookup of something just created)  -> primary, reason not_found
//                6. the row's version < minVersion (the caller knows a newer version exists: a config.changed
//                   invalidation, its own write)                             -> primary, reason min_version
//                7. accept(rows) is false (a caller-specific freshness rule) -> primary, reason rejected
//              otherwise the replica's answer is used, reason ok.
//
// Checks 5-7 are the freshness-aware path: they turn "the replica may be behind" into "this answer is not behind
// what I already know", at the cost of a second (primary) read only when it matters.
//
// Metric: ep_pg_read_route_total{service,route,class,target,reason}. Each answer's source is also recorded in the
// request's read context (context.ts), from which the HTTP services set X-EP-Read-Source.
// Call sites and their classes are listed in docs/postgres-notes.md ("Read routing"); tests/sharding checks the
// list against the code.

import { Counter } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';
import { recordReadSource } from './context.js';
import type { LagReading } from './lag.js';

export type ReadClass = 'primary' | 'tolerant';
export type ReadTarget = 'primary' | 'replica';
export type ReadReason = 'class_primary' | 'no_replica' | 'probe_down' | 'lag' | 'ok' | 'replica_error' | 'not_found' | 'min_version' | 'rejected';

export interface Queryable {
  query(text: string, values?: unknown[]): Promise<{ rows: any[]; rowCount: number | null }>;
}

export interface ReadOpts<R = Record<string, unknown>> {
  /** The call site, e.g. 'cfg.snapshot': a metric label and the key of the classification table. */
  route: string;
  class: ReadClass;
  /** The version the answer must have reached (null / undefined / 0 = no requirement). Needs versionOf. */
  minVersion?: number | bigint | null;
  /** The version of the answer, read from its first row. */
  versionOf?: (row: R) => number | bigint | null | undefined;
  /** An empty answer from the replica is confirmed on the primary (something just created must be found). */
  primaryOnEmpty?: boolean;
  /** A caller-specific check of the replica's answer; false = read the primary instead. */
  accept?: (rows: R[]) => boolean;
}

export interface RoutedResult<R> {
  rows: R[];
  rowCount: number | null;
  source: ReadTarget;
  reason: ReadReason;
}

export interface LagSource {
  fresh(maxAgeMs: number, now?: number): LagReading;
}

export interface ReadRouterOptions {
  service: string;
  primary: Queryable;
  replica?: Queryable;
  /** The app-side lag probe on the replica (lag.ts ReplicaLagProbe). Without one, tolerant reads use the primary. */
  probe?: LagSource;
  /** REPLICA_MAX_LAG_MS: above this measured staleness tolerant reads go to the primary. */
  maxLagMs: number;
  /** A probe reading older than this counts as no reading (the probe stopped). */
  probeMaxAgeMs: number;
  metrics?: ReadRouterMetrics;
  clock?: () => number;
}

export class ReadRouterMetrics {
  readonly routes: Counter<'service' | 'route' | 'class' | 'target' | 'reason'>;
  constructor(registry: Registry) {
    this.routes = new Counter({
      name: 'ep_pg_read_route_total',
      help: 'Reads by call site, class (primary | tolerant), where they were answered (primary | replica) and why (ok, lag, probe_down, no_replica, min_version, not_found, rejected, replica_error, class_primary).',
      labelNames: ['service', 'route', 'class', 'target', 'reason'],
      registers: [registry],
    });
  }
}

const toBig = (v: number | bigint) => (typeof v === 'bigint' ? v : BigInt(Math.trunc(v)));

export class ReadRouter {
  constructor(private readonly o: ReadRouterOptions) {
    if (o.maxLagMs < 0) throw new Error('maxLagMs must be >= 0');
  }

  get hasReplica(): boolean {
    return this.o.replica !== undefined;
  }

  /** Where a read of this class goes before it runs (checks 1-3); pure apart from the probe reading. */
  decide(cls: ReadClass, now = (this.o.clock ?? Date.now)()): { target: ReadTarget; reason: ReadReason } {
    if (cls === 'primary') return { target: 'primary', reason: 'class_primary' };
    if (!this.o.replica) return { target: 'primary', reason: 'no_replica' };
    const r = this.o.probe?.fresh(this.o.probeMaxAgeMs, now);
    if (!r || !r.ok || r.lagS === null) return { target: 'primary', reason: 'probe_down' };
    if (r.lagS * 1000 > this.o.maxLagMs) return { target: 'primary', reason: 'lag' };
    return { target: 'replica', reason: 'ok' };
  }

  /** Checks 5-7 on the replica's answer: null = keep it, else the reason to read the primary instead. */
  static check<R>(rows: R[], opts: ReadOpts<R>): ReadReason | null {
    if (rows.length === 0) return opts.primaryOnEmpty ? 'not_found' : null;
    if (opts.minVersion !== undefined && opts.minVersion !== null && toBig(opts.minVersion) > 0n) {
      if (!opts.versionOf) throw new Error(`read ${opts.route}: minVersion needs versionOf`);
      const v = opts.versionOf(rows[0]);
      if (v === null || v === undefined || toBig(v) < toBig(opts.minVersion)) return 'min_version';
    }
    if (opts.accept && !opts.accept(rows)) return 'rejected';
    return null;
  }

  async read<R = Record<string, any>>(text: string, values: unknown[], opts: ReadOpts<R>): Promise<RoutedResult<R>> {
    // checked before any query: inside the replica attempt it would be swallowed as a replica_error fallback
    if (opts.minVersion !== undefined && opts.minVersion !== null && !opts.versionOf) throw new Error(`read ${opts.route}: minVersion needs versionOf`);
    const d = this.decide(opts.class);
    if (d.target === 'replica') {
      let fallback: ReadReason | null;
      try {
        const r = await this.o.replica!.query(text, values);
        fallback = ReadRouter.check(r.rows as R[], opts);
        if (fallback === null) return this.done(opts, 'replica', 'ok', r);
      } catch {
        fallback = 'replica_error';
      }
      return this.done(opts, 'primary', fallback, await this.o.primary.query(text, values));
    }
    return this.done(opts, 'primary', d.reason, await this.o.primary.query(text, values));
  }

  private done<R>(opts: ReadOpts<R>, target: ReadTarget, reason: ReadReason, r: { rows: any[]; rowCount: number | null }): RoutedResult<R> {
    this.o.metrics?.routes.inc({ service: this.o.service, route: opts.route, class: opts.class, target, reason });
    recordReadSource(target);
    return { rows: r.rows as R[], rowCount: r.rowCount, source: target, reason };
  }
}

/** A router that always reads the primary (services or tests without a replica), same interface. */
export function primaryOnlyRouter(service: string, primary: Queryable, metrics?: ReadRouterMetrics): ReadRouter {
  return new ReadRouter({ service, primary, maxLagMs: 0, probeMaxAgeMs: 0, metrics });
}
