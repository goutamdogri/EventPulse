// Stage 6 (step 5b, S6-F5): the shard directory over HTTP, behind AdminKeyGuard.
//
//   GET    /v1/admin/shards                       the registry (DSNs carry no credentials)
//   POST   /v1/admin/shards                       register a shard (state spare: migrated, not used yet)
//   PATCH  /v1/admin/shards/:shardId              weight and / or state (active | draining | spare | retired)
//   GET    /v1/admin/shards/map                   directory epoch, this router's epoch, tenants per shard
//   GET    /v1/admin/directory/audit?limit=50     who changed what
//   POST   /v1/admin/tenants                      create a tenant: placed first (503 directory_unavailable when the
//                                                 directory is down), then its row
//   GET    /v1/admin/tenants/:tenantId/placement  placement, override, where it should be (target)
//   PUT    /v1/admin/tenants/:tenantId/override   pin { shard_id, reason }; a placed tenant elsewhere is NOT moved:
//                                                 202 with a PLANNED migration (step 6a; the tenant migrator runs it)
//   DELETE /v1/admin/tenants/:tenantId/override   unpin
//   GET    /v1/admin/hot-tenants                  step 7a (S6-F7): the hot list (salted events.raw keys, auto | manual)
//   GET    /v1/admin/tenants/:tenantId/salting    one tenant's entry (404 when not salted)
//   PUT    /v1/admin/tenants/:tenantId/salting    { buckets: 1|2|4|8|16|32, reason? }: salt (source manual; an auto
//                                                 entry becomes manual: the detector never touches it again)
//   DELETE /v1/admin/tenants/:tenantId/salting    unsalt (auto or manual; the detector may salt it again later)
//   Hot-list changes publish config.changed kind=hot_list (ingest nodes reload their list).
//
// Operator (audit): header X-EP-Operator, default "admin-api". Every change bumps the map epoch and publishes
// config.changed kind=shard_map from the directory's outbox.
import { BadRequestException, Body, NotFoundException, Controller, Delete, Get, Headers, HttpCode, Param, Patch, Post, Put, Query, Res, UseGuards } from '@nestjs/common';
import type { Response } from 'express';
import { HotTenants, MigrationStore, SALT_BUCKETS, SHARD_STATES, isSaltBuckets } from '@eventpulse/shard-router';
import type { ShardState } from '@eventpulse/shard-router';
import { AdminKeyGuard } from '../common/admin-key.guard.js';
import { isPlainObject, tenantParam } from '../common/http.js';
import { AdminMetrics } from '../observability/metrics.js';
import { DirectoryService, viaHttp } from './directory.service.js';

const SHARD_ID_RE = /^s[0-9]{1,4}$/;
const operatorOf = (h: string | undefined) => (h && /^[\w.@:-]{1,64}$/.test(h) ? h : 'admin-api');
function shardParam(id: unknown, what = 'shard_id'): string {
  if (typeof id !== 'string' || !SHARD_ID_RE.test(id)) throw new BadRequestException(`${what} must look like s2 (s + 1-4 digits)`);
  return id;
}
function dsn(v: unknown, what: string, required: boolean): string | null {
  if (v === undefined || v === null) {
    if (required) throw new BadRequestException(`${what} is required`);
    return null;
  }
  if (typeof v !== 'string' || !/^postgres(ql)?:\/\//.test(v)) throw new BadRequestException(`${what} must be a postgres:// URL`);
  if (new URL(v).password) throw new BadRequestException(`${what} must not carry a password: services add their own credentials`);
  return v;
}

@Controller('v1/admin')
@UseGuards(AdminKeyGuard)
export class DirectoryController {
  constructor(private readonly dir: DirectoryService, private readonly metrics: AdminMetrics) {}

  @Get('shards')
  async shards() {
    const { store } = this.dir.need();
    return { shards: await viaHttp(() => store.shards()) };
  }

  @Post('shards')
  @HttpCode(201)
  async register(@Body() body: unknown, @Headers('x-ep-operator') op: string | undefined) {
    if (!isPlainObject(body)) throw new BadRequestException('body must be an object');
    const weight = body.weight === undefined ? 1 : Number(body.weight);
    if (!(weight > 0)) throw new BadRequestException('weight must be > 0');
    const s = {
      shardId: shardParam(body.shard_id),
      dsnTxn: dsn(body.dsn_txn, 'dsn_txn', true)!,
      dsnSession: dsn(body.dsn_session, 'dsn_session', true)!,
      dsnReplica: dsn(body.dsn_replica, 'dsn_replica', false),
      weight,
    };
    const { store } = this.dir.need();
    const r = await this.metrics.track('shard', () => viaHttp(() => store.registerShard(s, operatorOf(op))));
    return this.dir.refreshed({ shard: r.result, map_epoch: r.epoch });
  }

  @Patch('shards/:shardId')
  async patch(@Param('shardId') id: string, @Body() body: unknown, @Headers('x-ep-operator') op: string | undefined) {
    if (!isPlainObject(body)) throw new BadRequestException('body must be an object');
    const patch: { weight?: number; state?: ShardState } = {};
    if (body.weight !== undefined) patch.weight = Number(body.weight);
    if (body.state !== undefined) {
      if (!(SHARD_STATES as readonly unknown[]).includes(body.state)) throw new BadRequestException(`state must be one of ${SHARD_STATES.join(', ')}`);
      patch.state = body.state as ShardState;
    }
    if (patch.weight === undefined && patch.state === undefined) throw new BadRequestException('nothing to change: weight and / or state');
    const { store } = this.dir.need();
    const r = await this.metrics.track('shard', () => viaHttp(() => store.updateShard(shardParam(id, 'shardId'), patch, operatorOf(op))));
    return this.dir.refreshed({ shard: r.result, map_epoch: r.epoch });
  }

  @Get('shards/map')
  async map() {
    const { store, router } = this.dir.need();
    const [epoch, counts, shards] = await viaHttp(() => Promise.all([store.epoch(), store.counts(), store.shards()]));
    return { epoch, router: { epoch: router.epoch(), age_s: router.ageSeconds() }, shards: shards.map((s) => ({ shard_id: s.shardId, state: s.state, weight: s.weight, tenants: counts[s.shardId] ?? { active: 0, migrating: 0, overrides: 0 } })) };
  }

  @Get('directory/audit')
  async audit(@Query('limit') limit: string | undefined) {
    const n = limit === undefined ? 50 : Number(limit);
    if (!Number.isInteger(n) || n < 1 || n > 1000) throw new BadRequestException('limit must be 1-1000');
    const { store } = this.dir.need();
    return { audit: await viaHttp(() => store.audit(n)) };
  }

  @Post('tenants')
  async createTenant(@Body() body: unknown, @Headers('x-ep-operator') op: string | undefined, @Res({ passthrough: true }) res: Response) {
    if (!isPlainObject(body)) throw new BadRequestException('body must be an object');
    const tenantId = tenantParam(String(body.tenant_id ?? ''));
    const name = typeof body.name === 'string' && body.name.length > 0 && body.name.length <= 200 ? body.name : tenantId;
    const r = await this.metrics.track('tenant', () => this.dir.createTenant(tenantId, name, operatorOf(op)));
    res.status(r.created ? 201 : 200);
    return r;
  }

  @Get('tenants/:tenantId/placement')
  async placement(@Param('tenantId') tenantId: string) {
    const t = tenantParam(tenantId);
    const { store, router } = this.dir.need();
    const d = await viaHttp(() => store.tenant(t));
    let target: string | null = null;
    try {
      target = d.override?.shardId ?? d.placement?.shardId ?? router.targetShardFor(t).shardId;
    } catch {
      target = null; // no active shard / map not loaded
    }
    return { tenant_id: t, map_epoch: d.epoch, placement: d.placement, override: d.override, target_shard: target };
  }

  @Put('tenants/:tenantId/override')
  async pin(@Param('tenantId') tenantId: string, @Body() body: unknown, @Headers('x-ep-operator') op: string | undefined, @Res({ passthrough: true }) res: Response) {
    const t = tenantParam(tenantId);
    if (!isPlainObject(body)) throw new BadRequestException('body must be an object');
    const shardId = shardParam(body.shard_id);
    const reason = typeof body.reason === 'string' && body.reason.trim() ? body.reason.trim().slice(0, 500) : null;
    if (!reason) throw new BadRequestException('reason is required');
    const { store } = this.dir.need();
    const r = await this.metrics.track('override', () => viaHttp(() => store.setOverride(t, shardId, reason, operatorOf(op))));
    const placed = (await viaHttp(() => store.tenant(t))).placement;
    // pinning never moves data: a tenant placed elsewhere keeps being served there; S6-F6 (step 6a): a PLANNED
    // migration to the pinned shard is created (or the tenant's active one returned) for the tenant migrator to run
    let move: Record<string, unknown> | null = null;
    if (placed && placed.shardId !== shardId) {
      const migrations = new MigrationStore(store);
      const active = await viaHttp(() => migrations.active(t));
      const m = active ?? (await viaHttp(() => migrations.plan({ tenantId: t, targetShard: shardId, createdBy: operatorOf(op) })));
      move = { status: m.state.toLowerCase(), migration_id: m.migrationId, from: m.sourceShard, to: m.targetShard, existing: !!active };
    }
    res.status(move ? 202 : 200);
    return this.dir.refreshed({ override: r.result, map_epoch: r.epoch, move });
  }

  @Delete('tenants/:tenantId/override')
  async unpin(@Param('tenantId') tenantId: string, @Headers('x-ep-operator') op: string | undefined) {
    const t = tenantParam(tenantId);
    const { store } = this.dir.need();
    const r = await this.metrics.track('override', () => viaHttp(() => store.deleteOverride(t, operatorOf(op))));
    return this.dir.refreshed({ deleted: r.result === true, map_epoch: r.epoch });
  }

  @Get('hot-tenants')
  async hotTenants() {
    const { store } = this.dir.need();
    const [epoch, list] = await viaHttp(() => Promise.all([store.epoch(), new HotTenants(store).list()]));
    return { map_epoch: epoch, hot_tenants: list.map(hotView) };
  }

  @Get('tenants/:tenantId/salting')
  async salting(@Param('tenantId') tenantId: string) {
    const t = tenantParam(tenantId);
    const { store } = this.dir.need();
    const h = await viaHttp(() => new HotTenants(store).get(t));
    if (!h) throw new NotFoundException({ error: 'not_found', message: `tenant ${t} is not salted` });
    return hotView(h);
  }

  @Put('tenants/:tenantId/salting')
  async salt(@Param('tenantId') tenantId: string, @Body() body: unknown, @Headers('x-ep-operator') op: string | undefined) {
    const t = tenantParam(tenantId);
    if (!isPlainObject(body)) throw new BadRequestException('body must be an object');
    if (!isSaltBuckets(body.buckets)) throw new BadRequestException(`buckets must be one of ${SALT_BUCKETS.join(', ')}`);
    const reason = typeof body.reason === 'string' && body.reason.trim() ? { note: body.reason.trim().slice(0, 500) } : {};
    const { store } = this.dir.need();
    const hot = new HotTenants(store);
    const r = await this.metrics.track('salting', () => viaHttp(() => hot.set(t, body.buckets as number, 'manual', operatorOf(op), reason)));
    const row = r.hot ?? (await viaHttp(() => hot.get(t)));
    return { hot_tenant: row ? hotView(row) : null, changed: r.epoch !== null, map_epoch: r.epoch };
  }

  @Delete('tenants/:tenantId/salting')
  async unsalt(@Param('tenantId') tenantId: string, @Headers('x-ep-operator') op: string | undefined) {
    const t = tenantParam(tenantId);
    const { store } = this.dir.need();
    const r = await this.metrics.track('salting', () => viaHttp(() => new HotTenants(store).unset(t, operatorOf(op))));
    return { deleted: r.removed, map_epoch: r.epoch };
  }
}

function hotView(h: { tenantId: string; buckets: number; source: string; since: Date; epoch: number; reason: Record<string, unknown> }) {
  return { tenant_id: h.tenantId, buckets: h.buckets, source: h.source, since: h.since, epoch: h.epoch, reason: h.reason };
}
