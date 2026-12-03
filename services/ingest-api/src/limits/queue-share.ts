// S5-F10 (step 7): each tenant's share of the producer queue (events handed to the micro-batcher and not yet
// acknowledged by Kafka), so a flood that passes the limiter is visible. Measured only; no fairness is enforced
// (the "per-tenant fairness in the producer queue" knob of the plan stays off: the bulkhead bounds a tenant already).
import { Gauge } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';
import type { TenantLabels } from './limit-metrics.js';

export class TenantQueueShare {
  private readonly n = new Map<string, number>();
  private total = 0;

  constructor(registry: Registry, labels: TenantLabels) {
    const share = this;
    new Gauge({
      name: 'ep_ingest_queue_tenant_messages',
      help: 'Events of each tenant in the producer queue or in flight to Kafka on this node (tenant folded past TENANT_LABEL_MAX).',
      labelNames: ['tenant'],
      registers: [registry],
      collect() {
        this.reset();
        const folded = new Map<string, number>();
        for (const [t, v] of share.n) {
          const l = labels.label(t);
          folded.set(l, (folded.get(l) ?? 0) + v);
        }
        for (const [l, v] of folded) this.set({ tenant: l }, v);
      },
    });
    new Gauge({
      name: 'ep_ingest_queue_top_tenant_share',
      help: 'Largest share (0-1) one tenant has of the events in the producer queue on this node; 0 when empty.',
      registers: [registry],
      collect() {
        this.set(share.topShare());
      },
    });
  }

  add(tenant: string): void {
    this.n.set(tenant, (this.n.get(tenant) ?? 0) + 1);
    this.total++;
  }

  done(tenant: string): void {
    const v = this.n.get(tenant) ?? 0;
    if (v <= 1) this.n.delete(tenant);
    else this.n.set(tenant, v - 1);
    if (this.total > 0) this.total--;
  }

  of(tenant: string): number {
    return this.n.get(tenant) ?? 0;
  }

  topShare(): number {
    if (this.total === 0) return 0;
    let max = 0;
    for (const v of this.n.values()) max = Math.max(max, v);
    return max / this.total;
  }
}
