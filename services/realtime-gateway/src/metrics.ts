// realtime-gateway metrics (Stage 9). Prefix ep_gw_. Added by the step that uses them
// (docs/plans/stage-9-server-build-plan.md); tenant labels only through the TENANT_LABEL_MAX guard (step 1).
//
// Step 0:
//   ep_gw_build_info{gateway,version,protocol}    1 (gateway = GW_INSTANCE_ID; "instance" is Prometheus' target label)
//   ep_gw_ready                                   1 when /readyz answers 200
//   ep_gw_draining                                1 after SIGTERM
//   process_* / nodejs_*                          default collectors

import { Gauge, Registry, collectDefaultMetrics } from '@prometheus-io/client';
import { PROTOCOL_VERSION } from '@eventpulse/realtime-protocol';

export const VERSION = '0.0.1';

export class GatewayMetrics {
  readonly registry = new Registry();
  readonly buildInfo: Gauge<'gateway' | 'version' | 'protocol'>;
  readonly ready: Gauge;
  readonly draining: Gauge;

  constructor(instance: string) {
    collectDefaultMetrics({ register: this.registry });
    const registers = [this.registry];
    this.buildInfo = new Gauge({ name: 'ep_gw_build_info', help: 'Gateway build: GW_INSTANCE_ID, version, protocol version.', labelNames: ['gateway', 'version', 'protocol'], registers });
    this.buildInfo.labels(instance, VERSION, String(PROTOCOL_VERSION)).set(1);
    this.ready = new Gauge({ name: 'ep_gw_ready', help: '1 when /readyz answers 200.', registers });
    this.draining = new Gauge({ name: 'ep_gw_draining', help: '1 after SIGTERM (draining).', registers });
  }
}
