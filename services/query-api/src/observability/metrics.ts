// query-api metrics (S4-F8). No tenant label (cardinality, and the reserved __probe tenant stays out of tenant views).
import { Injectable } from "@nestjs/common";
import { RedisMetrics } from "@eventpulse/redis";
import {
  Counter,
  Histogram,
  Registry,
  collectDefaultMetrics,
} from "@prometheus-io/client";
import { registerBuildInfo, serviceIdentity } from '@eventpulse/metrics';
import { instrumentKafkaClients } from '@eventpulse/kafka-config';
import { newRegistry } from '@eventpulse/metrics';

export const FRESHNESS_PATHS = ["processor", "mv", "raw"] as const;
export type FreshnessPath = (typeof FRESHNESS_PATHS)[number];

@Injectable()
export class QueryMetrics {
  readonly registry = newRegistry(); // OpenMetrics: exemplars (Stage 7 step 2b)
  private redisMetricsOnce?: RedisMetrics;
  /** ep_redis_* on this registry, one instance for every Redis client of the process (ticket limiter, alert mirror). */
  get redis(): RedisMetrics {
    return (this.redisMetricsOnce ??= new RedisMetrics(this.registry));
  }
  readonly requests: Counter;
  readonly requestSeconds: Histogram;
  readonly readRows: Histogram;
  readonly chElapsed: Histogram;
  readonly freshness: Histogram;
  readonly probeTimeouts: Counter;
  readonly probeErrors: Counter;
  /** Stage 9 (S9-F5): POST /v1/realtime/ticket by result. */
  readonly ticketsIssued: Counter;

  constructor() {
    collectDefaultMetrics({ register: this.registry });
    // Stage 7 step 2a: ep_build_info, and the standard Kafka metrics of every client this process creates
    const id = serviceIdentity('query-api');
    registerBuildInfo(this.registry, id);
    instrumentKafkaClients(this.registry, id.service);
    const registers = [this.registry];
    this.requests = new Counter({
      name: "ep_query_api_requests_total",
      help: "Requests by route and HTTP status.",
      labelNames: ["route", "status"],
      registers,
    });
    this.requestSeconds = new Histogram({
      name: "ep_query_api_request_duration_seconds",
      help: "Request latency (auth + ClickHouse + serialization), per route.",
      labelNames: ["route"],
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1, 2, 5],
      registers,
    });
    this.readRows = new Histogram({
      name: "ep_query_api_clickhouse_read_rows",
      help: "Rows ClickHouse read for a request (X-ClickHouse-Summary), per route.",
      labelNames: ["route"],
      buckets: [10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8],
      registers,
    });
    this.chElapsed = new Histogram({
      name: "ep_query_api_clickhouse_elapsed_seconds",
      help: "Server-side ClickHouse time of a request, per route.",
      labelNames: ["route"],
      buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1, 2, 5],
      registers,
    });
    this.freshness = new Histogram({
      name: "ep_freshness_seconds",
      help: "End-to-end freshness from the active prober: marker accepted by ingest-api -> counted in a queryable result, per path (processor = Path B agg_1m FINAL, mv = Path A, raw = events_raw).",
      labelNames: ["path"],
      buckets: [0.25, 0.5, 1, 1.5, 2, 3, 4, 5, 7.5, 10, 15, 20, 30],
      registers,
    });
    this.probeTimeouts = new Counter({
      name: "ep_freshness_probe_timeouts_total",
      help: "Markers not visible within PROBE_TIMEOUT_MS, per path.",
      labelNames: ["path"],
      registers,
    });
    this.probeErrors = new Counter({
      name: "ep_freshness_probe_errors_total",
      help: "Probe rounds that failed (ingest-api or ClickHouse unreachable), by stage.",
      labelNames: ["stage"],
      registers,
    });
    this.ticketsIssued = new Counter({
      name: "ep_rt_tickets_issued_total",
      help: "POST /v1/realtime/ticket by result: ok | rate_limited | forbidden | not_configured | limiter_unavailable (401 is counted by the guard path, not here).",
      labelNames: ["result"],
      registers,
    });
    for (const r of ["ok", "rate_limited", "forbidden", "not_configured", "limiter_unavailable"]) this.ticketsIssued.labels(r).inc(0);
    for (const p of FRESHNESS_PATHS) this.probeTimeouts.labels(p).inc(0);
  }
}
