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

import { Counter, Gauge, Registry, collectDefaultMetrics } from '@prometheus-io/client';
import { PROTOCOL_VERSION } from '@eventpulse/realtime-protocol';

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
    for (const t of ['ws', 'sse']) this.connections.labels(t).set(0);
    this.subscriptions.labels('aggregates').set(0);
  }
}
