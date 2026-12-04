// S5-F10 (step 7): in-flight bounds of POST /v1/events on this node.
//
//   NodeGuard       INGEST_MAX_INFLIGHT requests at once on the node, whoever sends them -> 503 (load shedding:
//                   protects the node, says nothing about a tenant)
//   TenantBulkhead  limits.max_inflight requests at once per tenant -> 429 reason=inflight (tenant policy: a tenant
//                   whose requests are slow, e.g. Kafka backpressure on its partitions, cannot take every slot)
//
// A slot is held from the check until the response is done or the connection closes (finish, error, client
// abort): releaseOnClose() releases it exactly once.
import type { Response } from 'express';

export class NodeGuard {
  private n = 0;
  /** max 0 = off. */
  constructor(readonly max: number) {}
  get inflight() {
    return this.n;
  }
  tryAcquire(): boolean {
    if (this.max > 0 && this.n >= this.max) return false;
    this.n++;
    return true;
  }
  release(): void {
    if (this.n > 0) this.n--;
  }
}

export class TenantBulkhead {
  private readonly inflight = new Map<string, number>();

  tryAcquire(tenant: string, max: number): boolean {
    const n = this.inflight.get(tenant) ?? 0;
    if (n >= max) return false;
    this.inflight.set(tenant, n + 1);
    return true;
  }

  release(tenant: string): void {
    const n = this.inflight.get(tenant) ?? 0;
    if (n <= 1) this.inflight.delete(tenant); // the map only holds tenants with requests in flight
    else this.inflight.set(tenant, n - 1);
  }

  of(tenant: string): number {
    return this.inflight.get(tenant) ?? 0;
  }

  /** Tenants with at least one request in flight. */
  get tenants(): number {
    return this.inflight.size;
  }

  entries(): IterableIterator<[string, number]> {
    return this.inflight.entries();
  }
}

/** Calls `release` once, when the response finishes or its connection closes (whichever comes first). */
export function releaseOnClose(res: Response, release: () => void): void {
  let done = false;
  const once = () => {
    if (done) return;
    done = true;
    release();
  };
  res.once('finish', once);
  res.once('close', once);
}

export function inflightResponse(res: Response, tenant: string, max: number): void {
  const body = JSON.stringify({ statusCode: 429, error: 'too_many_inflight', reason: 'inflight', message: `tenant ${tenant} has ${max} requests in flight on this node`, max_inflight: max });
  res.writeHead(429, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(body), 'Retry-After': '1' });
  res.end(body);
}

export function nodeOverloadedResponse(res: Response, max: number, retryAfterS: number): void {
  const body = JSON.stringify({ statusCode: 503, error: 'Service Unavailable', message: `node has ${max} requests in flight`, reason: 'node_overloaded' });
  res.writeHead(503, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(body), 'Retry-After': String(retryAfterS) });
  res.end(body);
}
