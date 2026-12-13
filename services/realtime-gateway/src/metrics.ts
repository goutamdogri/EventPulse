// realtime-gateway metrics (Stage 9). Prefix ep_gw_. Added by the step that uses them
// (docs/plans/stage-9-server-build-plan.md). Tenant labels only through TenantLabels (TENANT_LABEL_MAX, then
// "__other__"). "instance" is Prometheus' target label: the gateway's own id is the label `gateway`.
//
// Step 0:
//   ep_gw_build_info{gateway,version,protocol}    1
//   ep_gw_ready                                   1 when /readyz answers 200
//   ep_gw_draining                                1 after SIGTERM
//   process_* / nodejs_*                          default collectors
// Step 1 (S9-F5):
//   ep_gw_connections{transport}                  open sessions
//   ep_gw_tenant_connections{tenant}              open sessions per tenant (folded past TENANT_LABEL_MAX)
//   ep_gw_handshakes_total{transport,result}      ok | draining | node_full | origin | rate_ip | bad_ticket | expired |
//                                                 forbidden | tenant_connections | rate_tenant | replayed | redis_down |
//                                                 bad_request (SSE subs)
//   ep_gw_subscriptions{channel}                  open subscriptions
//   ep_gw_client_frames_total{type,result}        ok | bad_request | forbidden | limit | rate_limited
//   ep_gw_closes_total{code}                      sessions closed by the server, by close code
//   ep_gw_forbidden_total{reason}                 client_tenant (a tenant field in a frame) | reserved_tenant
//   ep_gw_revocations_total{result}               closed (sessions closed by a key revocation) | none
//   ep_gw_replay_open_total                       handshakes accepted WITHOUT the single-use check (policy open, Redis down)
// Step 2 (S9-F1):
//   ep_gw_records_in_total{topic}                 records read (warm-up and live)
//   ep_gw_source_bytes_in_total{topic}            bytes read from Kafka (key + value; step 8: the fan-out cost)
//   ep_gw_decode_errors_total                     records that did not decode (skipped)
//   ep_gw_records_dropped_total{reason}           stale | beyond_retention | type_cap | unknown_window | reserved_tenant
//   ep_gw_cells_changed_total                     records that changed a cell
//   ep_gw_state_cells / ep_gw_state_tenants       state size
//   ep_gw_warmup_seconds / ep_gw_warmup_records_total   the start replay
//   ep_gw_consumer_lag{partition}                 high watermark - position (every 5 s)
//   ep_gw_frames_out_total{transport,type}        frames sent
//   ep_gw_bytes_out_total{transport}              bytes sent
//   ep_gw_snapshot_cells / ep_gw_snapshot_seconds (histograms) snapshot size and build time
//   ep_gw_event_loop_delay_seconds{quantile}      perf_hooks event loop delay (p50, p99, max over the scrape interval)
// Step 8 (S9-F6):
//   ep_gw_drain_closed_total{transport}           connections closed by the SIGTERM drain (goaway + 1012)
//   ep_gw_reconnects_total{transport}             connections that came back (WS resume, SSE Last-Event-ID or cookie)
// Step 9 (S9-F9):
//   ep_gw_serialize_seconds{kind}                 one serialization of an update body (per group flush) or snapshot data
//   ep_gw_serialize_reuse_total{kind}             frames built from an already serialized body (serialize-once at work)
//   ep_gw_frame_bytes{type}                       size of frames to clients (update, snapshot), bytes before deflate

import { monitorEventLoopDelay } from 'node:perf_hooks';
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';
import { PIPELINE_STATES, PROTOCOL_VERSION } from '@eventpulse/realtime-protocol';

export const VERSION = '0.0.1';
export const OTHER_TENANT = '__other__';

/** The first `max` tenants keep their own label value; later ones share OTHER_TENANT. */
export class TenantLabels {
  private readonly seen = new Set<string>();
  constructor(readonly max: number) {}
  label(tenant: string): string {
    if (this.seen.has(tenant)) return tenant;
    if (this.seen.size < this.max) {
      this.seen.add(tenant);
      return tenant;
    }
    return OTHER_TENANT;
  }
}

export class GatewayMetrics {
  readonly registry = new Registry();
  readonly buildInfo: Gauge<'gateway' | 'version' | 'protocol'>;
  readonly ready: Gauge;
  readonly draining: Gauge;
  readonly connections: Gauge<'transport'>;
  readonly tenantConnections: Gauge<'tenant'>;
  readonly handshakes: Counter<'transport' | 'result'>;
  readonly subscriptions: Gauge<'channel'>;
  readonly clientFrames: Counter<'type' | 'result'>;
  readonly closes: Counter<'code'>;
  readonly forbidden: Counter<'reason'>;
  readonly revocations: Counter<'result'>;
  readonly replayOpen: Counter;
  readonly recordsIn: Counter<'topic'>;
  readonly sourceBytesIn: Counter<'topic'>;
  readonly drainClosed: Counter<'transport'>;
  readonly reconnects: Counter<'transport'>;
  readonly serializeSeconds: Histogram<'kind'>;
  readonly serializeReuse: Counter<'kind'>;
  readonly frameBytes: Histogram<'type'>;
  readonly decodeErrors: Counter;
  readonly recordsDropped: Counter<'reason'>;
  readonly cellsChanged: Counter;
  readonly stateCells: Gauge;
  readonly stateTenants: Gauge;
  readonly warmupSeconds: Gauge;
  readonly warmupRecords: Counter;
  readonly consumerLag: Gauge<'partition'>;
  readonly framesOut: Counter<'transport' | 'type'>;
  readonly bytesOut: Counter<'transport'>;
  readonly snapshotCells: Histogram;
  readonly snapshotSeconds: Histogram;
  readonly updatesIn: Counter;
  readonly cellsSent: Counter;
  readonly updatesSent: Counter;
  readonly conflated: Counter;
  readonly tickSeconds: Histogram;
  readonly tickOverruns: Counter;
  readonly subSendInterval: Histogram;
  readonly groups: Gauge;
  readonly sendDelay: Histogram;
  readonly connBuffered: Histogram;
  readonly totalBuffered: Gauge;
  readonly pausedConnections: Gauge;
  readonly slowDisconnects: Counter<'transport' | 'reason'>;
  readonly pendingCells: Gauge;
  readonly pendingOverflow: Counter;
  readonly pauses: Counter;
  readonly resyncs: Counter<'reason'>;
  readonly resumes: Counter<'transport' | 'result'>;
  readonly resumeReplayed: Counter;
  readonly detachedSessions: Gauge;
  readonly detachedBytes: Gauge;
  readonly resumeEvictions: Counter<'reason'>;
  readonly pipelineStatus: Gauge<'status'>;
  readonly dataAge: Gauge;
  readonly probeAge: Gauge;
  readonly statusFrames: Counter<'cause'>;
  readonly idleFrames: Counter;
  readonly freshnessFetches: Counter<'result'>;
  readonly alertRecords: Counter<'outcome'>;
  readonly alertsHeld: Gauge<'state'>;
  readonly usagePolls: Counter<'result'>;
  readonly usageTenants: Gauge;
  readonly eventLoopDelay: Gauge<'quantile'>;
  readonly tenants: TenantLabels;

  constructor(gateway: string, tenantLabelMax = 100) {
    this.tenants = new TenantLabels(tenantLabelMax);
    collectDefaultMetrics({ register: this.registry });
    const registers = [this.registry];
    this.buildInfo = new Gauge({ name: 'ep_gw_build_info', help: 'Gateway build: GW_INSTANCE_ID, version, protocol version.', labelNames: ['gateway', 'version', 'protocol'], registers });
    this.buildInfo.labels(gateway, VERSION, String(PROTOCOL_VERSION)).set(1);
    this.ready = new Gauge({ name: 'ep_gw_ready', help: '1 when /readyz answers 200.', registers });
    this.draining = new Gauge({ name: 'ep_gw_draining', help: '1 after SIGTERM (draining).', registers });
    this.connections = new Gauge({ name: 'ep_gw_connections', help: 'Open sessions by transport.', labelNames: ['transport'], registers });
    this.tenantConnections = new Gauge({ name: 'ep_gw_tenant_connections', help: 'Open sessions per tenant (folded into __other__ past TENANT_LABEL_MAX).', labelNames: ['tenant'], registers });
    this.handshakes = new Counter({ name: 'ep_gw_handshakes_total', help: 'Connection attempts by transport and result (ok, or why refused).', labelNames: ['transport', 'result'], registers });
    this.subscriptions = new Gauge({ name: 'ep_gw_subscriptions', help: 'Open subscriptions by channel.', labelNames: ['channel'], registers });
    this.clientFrames = new Counter({ name: 'ep_gw_client_frames_total', help: 'Client frames by type and result.', labelNames: ['type', 'result'], registers });
    this.closes = new Counter({ name: 'ep_gw_closes_total', help: 'Sessions closed by the server, by close code.', labelNames: ['code'], registers });
    this.forbidden = new Counter({ name: 'ep_gw_forbidden_total', help: 'Refused cross-tenant attempts: client_tenant (a tenant field in a frame), reserved_tenant.', labelNames: ['reason'], registers });
    this.revocations = new Counter({ name: 'ep_gw_revocations_total', help: 'API key revocations seen on config.changed: closed (sessions closed) | none (no session of that key here).', labelNames: ['result'], registers });
    this.replayOpen = new Counter({ name: 'ep_gw_replay_open_total', help: 'Handshakes accepted without the single-use check (TICKET_REPLAY_POLICY=open while Redis was down).', registers });
    this.recordsIn = new Counter({ name: 'ep_gw_records_in_total', help: 'Records read from the source topics (warm-up and live).', labelNames: ['topic'], registers });
    this.sourceBytesIn = new Counter({ name: 'ep_gw_source_bytes_in_total', help: 'Bytes (key + value) read from the source topics: each instance reads every partition, so the broker egress is this times the instances (step 8 fan-out).', labelNames: ['topic'], registers });
    this.decodeErrors = new Counter({ name: 'ep_gw_decode_errors_total', help: 'aggregates.out records that did not decode (skipped).', registers });
    this.recordsDropped = new Counter({ name: 'ep_gw_records_dropped_total', help: 'Records not applied to the state, by reason.', labelNames: ['reason'], registers });
    this.cellsChanged = new Counter({ name: 'ep_gw_cells_changed_total', help: 'Records that changed a cell of the state.', registers });
    this.stateCells = new Gauge({ name: 'ep_gw_state_cells', help: 'Windows held in the state (all tenants, specs, types).', registers });
    this.stateTenants = new Gauge({ name: 'ep_gw_state_tenants', help: 'Tenants with state.', registers });
    this.warmupSeconds = new Gauge({ name: 'ep_gw_warmup_seconds', help: 'Duration of the start replay of aggregates.out (0 until done).', registers });
    this.warmupRecords = new Counter({ name: 'ep_gw_warmup_records_total', help: 'Records read during the start replay.', registers });
    this.consumerLag = new Gauge({ name: 'ep_gw_consumer_lag', help: 'aggregates.out high watermark minus this instance position, per partition.', labelNames: ['partition'], registers });
    this.framesOut = new Counter({ name: 'ep_gw_frames_out_total', help: 'Frames sent to clients by transport and frame type.', labelNames: ['transport', 'type'], registers });
    this.bytesOut = new Counter({ name: 'ep_gw_bytes_out_total', help: 'Bytes of frames sent to clients by transport.', labelNames: ['transport'], registers });
    this.snapshotCells = new Histogram({ name: 'ep_gw_snapshot_cells', help: 'Cells per snapshot.', buckets: [0, 1, 10, 60, 120, 300, 600, 1500, 3000], registers });
    this.snapshotSeconds = new Histogram({ name: 'ep_gw_snapshot_seconds', help: 'Time to build and send one snapshot.', buckets: [0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1], registers });
    // Step 3: throttling and conflation. Conflation ratio = rate(updates_in) / rate(cells_sent) (recording rule
    // ep_gw:conflation_ratio:rate1m); above 1 means changes were merged before they were sent.
    this.updatesIn = new Counter({ name: 'ep_gw_updates_in_total', help: 'Cell changes routed to subscription groups (one per matching group).', registers });
    this.cellsSent = new Counter({ name: 'ep_gw_cells_sent_total', help: 'Cells sent in update frames (per member).', registers });
    this.updatesSent = new Counter({ name: 'ep_gw_updates_sent_total', help: 'Update frames handed to subscriptions.', registers });
    this.conflated = new Counter({ name: 'ep_gw_conflated_total', help: 'Dirty cells overwritten by a newer change before they were sent (per group).', registers });
    this.tickSeconds = new Histogram({ name: 'ep_gw_tick_seconds', help: 'Time of one scheduler tick (flushing every due group).', buckets: [0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25], registers });
    this.tickOverruns = new Counter({ name: 'ep_gw_tick_overruns_total', help: 'Scheduler ticks that took longer than GW_TICK_MS.', registers });
    this.subSendInterval = new Histogram({ name: 'ep_gw_sub_send_interval_seconds', help: 'Time between two update frames of one subscription (its effective rate).', buckets: [0.01, 0.05, 0.1, 0.2, 0.25, 0.3, 0.5, 1, 2, 5, 10], registers });
    this.groups = new Gauge({ name: 'ep_gw_sub_groups', help: 'Subscription groups (subscriptions sharing tenant, spec, metric, types and rate).', registers });
    // Step 4: backpressure. Buffered = bytes queued for a client and not yet written (WS bufferedAmount, SSE
    // writableLength), sampled every 250 ms.
    this.sendDelay = new Histogram({ name: 'ep_gw_send_delay_seconds', help: 'From the start of a scheduler tick to one member send (isolation: flat while a client is slow).', buckets: [0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25], registers });
    this.connBuffered = new Histogram({ name: 'ep_gw_conn_buffered_bytes', help: 'Bytes queued per connection (sampled every 250 ms).', buckets: [0, 1024, 16384, 65536, 262144, 1048576, 4194304, 16777216], registers });
    this.totalBuffered = new Gauge({ name: 'ep_gw_total_buffered_bytes', help: 'Bytes queued over all connections (node guard input).', registers });
    this.pausedConnections = new Gauge({ name: 'ep_gw_paused_connections', help: 'Connections paused by backpressure.', registers });
    this.slowDisconnects = new Counter({ name: 'ep_gw_slow_disconnects_total', help: 'Slow clients closed: grace (paused too long), hard (buffer cap), node_guard (node total).', labelNames: ['transport', 'reason'], registers });
    this.pendingCells = new Gauge({ name: 'ep_gw_pending_cells', help: 'Cells pending for paused connections.', registers });
    this.pendingOverflow = new Counter({ name: 'ep_gw_pending_overflow_total', help: 'Pending maps dropped (GW_PENDING_MAX_CELLS): a fresh snapshot follows on resume.', registers });
    this.pauses = new Counter({ name: 'ep_gw_pauses_total', help: 'Connections paused (buffered above GW_BUFFER_HIGH).', registers });
    for (const t of ['ws', 'sse']) for (const r of ['grace', 'hard', 'node_guard']) this.slowDisconnects.labels(t, r);
    // Step 5: sequencing, resume, resync.
    this.resyncs = new Counter({ name: 'ep_gw_resyncs_total', help: 'Fresh snapshots of a running subscription: client (requested) or a server reason (overflow).', labelNames: ['reason'], registers });
    this.resumes = new Counter({ name: 'ep_gw_resumes_total', help: 'Subscribes that asked to resume: resumed, or why a snapshot was sent instead.', labelNames: ['transport', 'result'], registers });
    this.resumeReplayed = new Counter({ name: 'ep_gw_resume_replayed_frames_total', help: 'Frames replayed from rings on resume.', registers });
    this.detachedSessions = new Gauge({ name: 'ep_gw_detached_sessions', help: 'Closed connections whose subscriptions are kept for resume.', registers });
    this.detachedBytes = new Gauge({ name: 'ep_gw_detached_bytes', help: 'Bytes held for detached sessions (rings + pending), capped by GW_RESUME_MAX_BYTES.', registers });
    this.resumeEvictions = new Counter({ name: 'ep_gw_resume_evictions_total', help: 'Detached sessions dropped before being resumed: ttl or bytes (the cap).', labelNames: ['reason'], registers });
    for (const r of ['client', 'overflow']) this.resyncs.labels(r);
    // Step 6: pipeline status and data age.
    this.pipelineStatus = new Gauge({ name: 'ep_gw_pipeline_status', help: 'Pipeline status as this gateway sees it: 1 for the current one of live, stalled, lagging, unknown.', labelNames: ['status'], registers });
    for (const st of PIPELINE_STATES) this.pipelineStatus.labels(st).set(0);
    this.dataAge = new Gauge({ name: 'ep_gw_data_age_seconds', help: 'Seconds since the newest emitted_at of any tenant aggregate read (NaN before the first).', registers });
    this.probeAge = new Gauge({ name: 'ep_gw_probe_age_seconds', help: 'Seconds since the newest pipeline probe aggregate (NaN before the first).', registers });
    this.dataAge.set(NaN);
    this.probeAge.set(NaN);
    this.statusFrames = new Counter({ name: 'ep_gw_status_broadcasts_total', help: 'Status broadcasts to all connections: change (pipeline or draining changed) or interval.', labelNames: ['cause'], registers });
    this.idleFrames = new Counter({ name: 'ep_gw_idle_frames_total', help: 'idle frames sent (a subscription quiet while the pipeline is live).', registers });
    this.freshnessFetches = new Counter({ name: 'ep_gw_freshness_fetches_total', help: 'GET /v1/freshness from query-api: ok or error.', labelNames: ['result'], registers });
    for (const r of ['ok', 'error']) this.freshnessFetches.labels(r);
    // Step 8: drain and reconnects
    this.drainClosed = new Counter({ name: 'ep_gw_drain_closed_total', help: 'Connections closed by the SIGTERM drain (goaway, then 1012 spread over GW_DRAIN_MS).', labelNames: ['transport'], registers });
    this.reconnects = new Counter({ name: 'ep_gw_reconnects_total', help: 'Connections that came back: a subscribe with resume (WS) or a Last-Event-ID / session cookie (SSE), counted once per connection.', labelNames: ['transport'], registers });
    for (const t of ['ws', 'sse']) (this.drainClosed.labels(t), this.reconnects.labels(t));
    // Step 9: serialize once, payload bounds
    this.serializeSeconds = new Histogram({ name: 'ep_gw_serialize_seconds', help: 'One serialization: an update body (once per group flush, shared by its members) or the data of a snapshot view.', labelNames: ['kind'], buckets: [0.00001, 0.00005, 0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05], registers });
    this.serializeReuse = new Counter({ name: 'ep_gw_serialize_reuse_total', help: 'Frames built from an already serialized body: group members after the first, snapshots from the cache.', labelNames: ['kind'], registers });
    this.frameBytes = new Histogram({ name: 'ep_gw_frame_bytes', help: 'Size of update and snapshot frames to clients (before permessage-deflate).', labelNames: ['type'], buckets: [256, 1024, 4096, 16384, 65536, 262144, 1048576], registers });
    for (const k of ['update', 'snapshot']) (this.serializeSeconds.labels(k), this.serializeReuse.labels(k), this.frameBytes.labels(k));
    // Step 10: usage channel
    this.usagePolls = new Counter({ name: 'ep_gw_usage_polls_total', help: 'Usage polls (one Redis pipeline per second while a tenant has a usage subscriber), by result: ok, error (Redis down: null samples).', labelNames: ['result'], registers });
    for (const r of ['ok', 'error']) this.usagePolls.labels(r);
    this.usageTenants = new Gauge({ name: 'ep_gw_usage_tenants', help: 'Tenants whose usage counters this instance reads (they have a usage subscriber).', registers });
    // Step 7: alerts.changed
    this.alertRecords = new Counter({ name: 'ep_gw_alert_records_total', help: 'alerts.changed records read, by outcome: applied, stale (relay duplicate), removed / absent (tombstone), decode_error.', labelNames: ['outcome'], registers });
    for (const o of ['applied', 'stale', 'removed', 'absent', 'decode_error']) this.alertRecords.labels(o);
    this.alertsHeld = new Gauge({ name: 'ep_gw_alerts', help: 'Rules with an alert state held for the alerts channel (all tenants), by state.', labelNames: ['state'], registers });
    const loop = monitorEventLoopDelay({ resolution: 10 });
    loop.enable();
    this.eventLoopDelay = new Gauge({
      name: 'ep_gw_event_loop_delay_seconds',
      help: 'Event loop delay over the last scrape interval (quantile 0.5, 0.99, 1 = max).',
      labelNames: ['quantile'],
      registers,
      collect() {
        this.labels('0.5').set(loop.percentile(50) / 1e9);
        this.labels('0.99').set(loop.percentile(99) / 1e9);
        this.labels('1').set(loop.max / 1e9);
        loop.reset();
      },
    });
    for (const r of ['stale', 'beyond_retention', 'type_cap', 'unknown_window', 'reserved_tenant', 'reserved_type']) this.recordsDropped.labels(r).inc(0);
    for (const t of ['ws', 'sse']) this.connections.labels(t).set(0);
    this.subscriptions.labels('aggregates').set(0);
    this.subscriptions.labels('alerts').set(0);
    this.subscriptions.labels('usage').set(0);
  }
}
