// GET /v1/events/:event_id, GET /v1/events (S4-F8). Raw events from events_raw FINAL, tenant-scoped.
import { Controller, Get, Inject, NotFoundException, Param, Query, UseGuards } from '@nestjs/common';
import { ApiKeyGuard, TenantId } from '../common/auth.guard.js';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { QueryMetrics } from '../observability/metrics.js';
import { meta } from './aggregates.controller.js';
import { CursorCodec } from './cursor.js';
import { BadRequest, iso, parseEventId, parseEventsQuery } from './range.js';
import { QueryRepository } from './repository.js';

@Controller('v1/events')
@UseGuards(ApiKeyGuard)
export class EventsController {
  private readonly cursors: CursorCodec;

  constructor(
    private readonly repo: QueryRepository,
    private readonly m: QueryMetrics,
    @Inject(CONFIG) private readonly cfg: AppConfig,
  ) {
    this.cursors = new CursorCodec(cfg.cursorSecret);
  }

  /** Another tenant's event id finds nothing: 404, the same as an id that never existed (no existence oracle). */
  @Get(':event_id')
  async event(@TenantId() tenant: string, @Param('event_id') id: string) {
    const t0 = performance.now();
    const r = await this.repo.event(tenant, parseEventId(id));
    if (r.rows.length === 0) throw new NotFoundException({ statusCode: 404, error: 'Not Found', message: 'no such event' });
    return { event: r.rows[0], meta: meta('event', this.m, r.stats, t0) };
  }

  @Get()
  async events(@TenantId() tenant: string, @Query() q: Record<string, unknown>) {
    const t0 = performance.now();
    const p = parseEventsQuery(q, this.cfg.limits);
    let range = { from: p.from, to: p.to, types: p.types };
    let after: { ts: number; id: string } | undefined;
    if (p.cursor) {
      const c = this.cursors.decode(p.cursor);
      if (p.hasRange && (c.from !== p.from || c.to !== p.to || c.types.join(',') !== p.types.join(','))) throw new BadRequest('the cursor belongs to another range or type filter: omit from / to / type, or start without a cursor');
      range = { from: c.from, to: c.to, types: c.types };
      after = { ts: c.afterTs, id: c.afterId };
    }
    const r = await this.repo.events(tenant, { ...range, limit: p.limit, afterTs: after?.ts, afterId: after?.id });
    const last = r.rows.at(-1);
    const next = r.more && last ? this.cursors.encode({ ...range, afterTs: Date.parse(last.occurred_at), afterId: last.event_id }) : null;
    return { from: iso(range.from), to: iso(range.to), types: range.types, events: r.rows, next_cursor: next, meta: meta('events', this.m, r.stats, t0, { limit: p.limit }) };
  }
}
