// Webhook endpoints (S5-F6; delivered to by the notifier, S5-F8): /v1/admin/tenants/:t/endpoints.
//
//   POST            create; generates the signing secret, stores it encrypted (WEBHOOK_SECRET_KEY), returns it ONCE
//   GET / GET :id   never the secret
//   PUT :id         replace url / description / enabled / max_concurrency / timeout_ms; If-Match = endpoint version
//   POST :id/rotate-secret  S5-F9: a new secret, returned ONCE; both sign for WEBHOOK_SECRET_OVERLAP_S (24 h), then
//                   the old one is dropped (lazily, by the next reader of the row)
//   DELETE :id      soft delete; 409 while enabled rules use it, unless ?force=true, which disables those rules first
//                   (each one a rule event) in the SAME transaction
//
// S5-F9: create and PUT check the destination (packages/ssrf-guard): the URL rules, then EVERY address its host
// resolves to. A block is 400 blocked_destination (an unresolvable host too), one webhook_security_audit row,
// ep_webhook_ssrf_blocked_total{stage="register"} and a log line. The notifier checks again at connect time.
//
// The secret is never in a response after the create (or a rotate), never in a log and never in config.changed: the notifier
// reads secret_enc from Postgres and decrypts it itself.
import { TENANT_DB, adminRead } from '../common/reads.js';
import type { TenantDb } from '@eventpulse/shard-router';
import { BadRequestException, ConflictException, Inject, Injectable, NotFoundException, PreconditionFailedException, ServiceUnavailableException } from '@nestjs/common';
import type { PoolClient } from 'pg';
import { ENDPOINT_ID_RE, newEndpointId } from '@eventpulse/rules';
import { decryptSecret, encryptSecret, generateSecret } from '@eventpulse/webhook-signing';
import { logBlock, resolveAndValidate, validateUrl, writeAudit } from '@eventpulse/ssrf-guard';
import type { AuditEntry } from '@eventpulse/ssrf-guard';
import { AdminMetrics } from '../observability/metrics.js';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { invalid, isPlainObject } from '../common/http.js';
import type { FieldError } from '../common/http.js';
import { TenantWriteService } from '../common/tenant-write.service.js';
import type { WriteCtx } from '../common/tenant-write.service.js';
import { ifMatchOk } from '../tenant-config/if-match.js';
import type { IfMatch } from '../tenant-config/if-match.js';
import { ruleView } from '../rules/rule-view.js';
import { logger } from '../log.js';

export interface EndpointInput {
  url: string;
  description: string | null;
  enabled: boolean;
  max_concurrency: number;
  timeout_ms: number;
}

export interface EndpointView extends EndpointInput {
  endpoint_id: string;
  tenant_id: string;
  version: number;
  created_at: string;
  updated_at: string;
}

const FIELDS = ['url', 'description', 'enabled', 'max_concurrency', 'timeout_ms'];

/** Validate an endpoint body (create and PUT: the whole document; optional fields take their defaults). */
export function parseEndpoint(body: unknown, allowHttp: boolean): { ok: true; endpoint: EndpointInput } | { ok: false; errors: FieldError[] } {
  if (!isPlainObject(body)) return { ok: false, errors: [{ path: '', message: 'must be a JSON object' }] };
  const errors: FieldError[] = [];
  for (const k of Object.keys(body)) if (!FIELDS.includes(k)) errors.push({ path: k, message: 'unknown field' });
  const url = body.url;
  if (typeof url !== 'string' || url.length === 0) errors.push({ path: 'url', message: 'required, a string' });
  else if (url.length > 2048) errors.push({ path: 'url', message: 'at most 2048 characters' });
  else {
    let u: URL | null = null;
    try {
      u = new URL(url);
    } catch {
      errors.push({ path: 'url', message: 'must be an absolute URL' });
    }
    if (u) {
      if (u.protocol !== 'https:' && !(allowHttp && u.protocol === 'http:')) errors.push({ path: 'url', message: allowHttp ? 'must be http(s)' : 'must be https (WEBHOOK_ALLOW_HTTP=true allows http for local testing)' });
      if (u.username || u.password) errors.push({ path: 'url', message: 'must not contain credentials' });
      if (u.hash) errors.push({ path: 'url', message: 'must not contain a fragment' });
    }
  }
  const d = body.description;
  if (d !== undefined && d !== null && (typeof d !== 'string' || d.length > 256)) errors.push({ path: 'description', message: 'a string of at most 256 characters' });
  if (body.enabled !== undefined && typeof body.enabled !== 'boolean') errors.push({ path: 'enabled', message: 'must be a boolean' });
  const int = (k: string, min: number, max: number) => {
    const v = body[k];
    if (v !== undefined && (!Number.isInteger(v) || (v as number) < min || (v as number) > max)) errors.push({ path: k, message: `an integer in [${min}, ${max}]` });
  };
  int('max_concurrency', 1, 32);
  int('timeout_ms', 100, 15000);
  if (errors.length) return { ok: false, errors };
  return {
    ok: true,
    endpoint: {
      url: url as string,
      description: (d as string | undefined) ?? null,
      enabled: (body.enabled as boolean | undefined) ?? true,
      max_concurrency: (body.max_concurrency as number | undefined) ?? 2,
      timeout_ms: (body.timeout_ms as number | undefined) ?? 5000,
    },
  };
}

export function endpointView(r: Record<string, unknown>): EndpointView {
  return {
    endpoint_id: r.endpoint_id as string,
    tenant_id: r.tenant_id as string,
    url: r.url as string,
    description: (r.description as string | null) ?? null,
    enabled: r.enabled as boolean,
    max_concurrency: Number(r.max_concurrency),
    timeout_ms: Number(r.timeout_ms),
    version: Number(r.version),
    created_at: (r.created_at as Date).toISOString(),
    updated_at: (r.updated_at as Date).toISOString(),
  };
}

const COLS = 'endpoint_id, tenant_id, url, description, enabled, max_concurrency, timeout_ms, version, created_at, updated_at';
const ONE_SQL = `SELECT ${COLS} FROM webhook_endpoints WHERE tenant_id = $1 AND endpoint_id = $2 AND deleted_at IS NULL`;

export interface WriteMeta {
  event_id: string;
  outbox_id: string;
  tenant_version: number;
}

@Injectable()
export class EndpointsService {
  constructor(
    @Inject(TENANT_DB) private readonly db: TenantDb,
    @Inject(CONFIG) private readonly cfg: AppConfig,
    private readonly writer: TenantWriteService,
    private readonly metrics: AdminMetrics,
  ) {}

  /**
   * S5-F9: may this URL be delivered to? The static rules, then every A / AAAA address of its host. On a block:
   * audit row + metric + log, then 400 blocked_destination.
   */
  async checkDestination(tenantId: string, endpointId: string | null, url: string): Promise<void> {
    const block = async (reason: string, message: string, ips: string[]) => {
      const e: AuditEntry = { tenantId, endpointId, stage: 'register', url, resolvedIps: ips, reason, message };
      this.metrics.ssrfBlocked.labels('register', reason).inc();
      logBlock('admin-api', e);
      await this.db.retryFenced(tenantId, (pool) => writeAudit(pool, e)).catch((err) => logger.error('[webhook_security_audit]', (err as Error).message));
      throw new BadRequestException({ error: 'blocked_destination', reason, message: `url: ${message}` });
    };
    const u = validateUrl(url, this.cfg.ssrf);
    if (!u.ok) {
      // a malformed URL / scheme / credentials are plain validation errors (parseEndpoint reports them); the rest is a destination
      if (u.reason === 'bad_url' || u.reason === 'scheme' || u.reason === 'userinfo') throw invalid([{ path: 'url', message: u.message }]);
      return block(u.reason, u.message, u.host && u.reason !== 'port' && u.reason !== 'hostname' && u.reason !== 'blocked_name' ? [u.host] : []);
    }
    const r = await resolveAndValidate(u.host, this.cfg.ssrf, this.cfg.resolver);
    if (!r.ok) return block(r.reason, r.message, r.addresses.map((a) => a.address));
  }

  private async tenantExists(tenantId: string) {
    // S6-F5: on the tenant's shard; a tenant without placement is unknown (NotPlacedError -> 404)
    const t = await this.db.read(tenantId, 'SELECT 1 FROM tenants WHERE tenant_id = $1', [tenantId], { route: 'endpoints.tenant_exists', class: 'primary' });
    if (t.rowCount === 0) throw new NotFoundException(`unknown tenant ${tenantId}`);
  }

  async list(tenantId: string): Promise<{ tenant_id: string; endpoints: EndpointView[] }> {
    await this.tenantExists(tenantId);
    const r = await this.db.read(tenantId, `SELECT ${COLS} FROM webhook_endpoints WHERE tenant_id = $1 AND deleted_at IS NULL ORDER BY endpoint_id`, [tenantId], { route: 'endpoints.list', class: adminRead() });
    return { tenant_id: tenantId, endpoints: r.rows.map(endpointView) };
  }

  /**
   * S5-F8 (9c): how the endpoint is doing. Breakers: one row per notifier instance (each keeps its own live breaker
   * and mirrors it to endpoint_breaker_state); `state` is the worst of them. Deliveries: action_log of the last hour.
   */
  async health(tenantId: string, id: string) {
    const ep = await this.get(tenantId, id); // 404 for an unknown / deleted endpoint
    const b = await this.db.read(
      tenantId,
      `SELECT instance, state, consecutive_failures, cooldown_ms, half_open_at, changed_at FROM endpoint_breaker_state WHERE endpoint_id = $1 ORDER BY instance`,
      [id], { route: 'endpoints.health_breakers', class: 'tolerant' });
    const d = await this.db.read(
      tenantId,
      `SELECT status, count(*)::int AS n, max(updated_at) AS last FROM action_log WHERE endpoint_id = $1 AND updated_at > now() - interval '1 hour' GROUP BY status`,
      [id], { route: 'endpoints.health_deliveries', class: 'tolerant' });
    const last = await this.db.read(
      tenantId,
      `SELECT last_status_code, last_error, updated_at FROM action_log WHERE endpoint_id = $1 AND last_error IS NOT NULL ORDER BY updated_at DESC LIMIT 1`,
      [id], { route: 'endpoints.health_last_error', class: 'tolerant' });
    const rank = { closed: 0, 'half-open': 1, open: 2 } as Record<string, number>;
    const worst = b.rows.reduce((w: string, r: any) => (rank[r.state] > rank[w] ? r.state : w), 'closed');
    return {
      endpoint_id: id,
      enabled: ep.enabled,
      breaker: { state: worst, instances: b.rows },
      deliveries_last_hour: Object.fromEntries(d.rows.map((r: any) => [r.status, r.n])),
      last_error: last.rows[0] ?? null,
    };
  }

  async get(tenantId: string, id: string): Promise<EndpointView> {
    await this.tenantExists(tenantId);
    const r = ENDPOINT_ID_RE.test(id) ? await this.db.read(tenantId, ONE_SQL, [tenantId, id], { route: 'endpoints.get', class: adminRead() }) : { rows: [] };
    if (!r.rows[0]) throw new NotFoundException(`unknown endpoint ${id}`);
    return endpointView(r.rows[0]);
  }

  async create(tenantId: string, body: unknown): Promise<EndpointView & WriteMeta & { secret: string }> {
    const mk = this.cfg.webhookSecretKey;
    if (!mk) throw new ServiceUnavailableException('WEBHOOK_SECRET_KEY is not configured: endpoint secrets cannot be stored');
    const p = parseEndpoint(body, this.cfg.webhookAllowHttp);
    if (!p.ok) throw invalid(p.errors);
    const e = p.endpoint;
    await this.tenantExists(tenantId); // 404 before any DNS work or audit row
    await this.checkDestination(tenantId, null, e.url);
    const secret = generateSecret();
    const { result, events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
      const r = await tx.query(
        `INSERT INTO webhook_endpoints (endpoint_id, tenant_id, url, description, enabled, secret_enc, max_concurrency, timeout_ms)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING ${COLS}`,
        [newEndpointId(), tenantId, e.url, e.description, e.enabled, encryptSecret(secret, mk), e.max_concurrency, e.timeout_ms],
      );
      const v = endpointView(r.rows[0]);
      await emit({ kind: 'endpoint', entityId: v.endpoint_id, entityVersion: v.version, entity: { ...v } });
      return v;
    });
    return { ...result, secret, ...meta(events[0]) };
  }

  async replace(tenantId: string, id: string, body: unknown, ifMatch: IfMatch): Promise<EndpointView & WriteMeta> {
    const p = parseEndpoint(body, this.cfg.webhookAllowHttp);
    if (!p.ok) throw invalid(p.errors);
    const e = p.endpoint;
    await this.checkDestination(tenantId, ENDPOINT_ID_RE.test(id) ? id : null, e.url);
    const { result, events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
      await this.current(tx, tenantId, id, ifMatch);
      const r = await tx.query(
        `UPDATE webhook_endpoints SET url = $3, description = $4, enabled = $5, max_concurrency = $6, timeout_ms = $7, version = version + 1, updated_at = now()
         WHERE tenant_id = $1 AND endpoint_id = $2 RETURNING ${COLS}`,
        [tenantId, id, e.url, e.description, e.enabled, e.max_concurrency, e.timeout_ms],
      );
      const v = endpointView(r.rows[0]);
      await emit({ kind: 'endpoint', entityId: v.endpoint_id, entityVersion: v.version, entity: { ...v } });
      return v;
    });
    return { ...result, ...meta(events[events.length - 1]) };
  }

  /**
   * S5-F9: a new signing secret, returned once. The current one keeps signing alongside it until
   * secret_overlap_until (now + WEBHOOK_SECRET_OVERLAP_S); then the notifier signs with the new one only. Rotating
   * again during an overlap ends that overlap at once: the pending secret becomes the current one, the oldest is
   * dropped. A config.changed (kind endpoint) makes the notifiers reload the row.
   */
  async rotateSecret(tenantId: string, id: string, ifMatch: IfMatch): Promise<EndpointView & WriteMeta & { secret: string; previous_secret_valid_until: string | null }> {
    const mk = this.cfg.webhookSecretKey;
    if (!mk) throw new ServiceUnavailableException('WEBHOOK_SECRET_KEY is not configured: endpoint secrets cannot be stored');
    const secret = generateSecret();
    const { result, events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
      await this.current(tx, tenantId, id, ifMatch);
      const cur = await tx.query('SELECT secret_enc, secret_next_enc FROM webhook_endpoints WHERE endpoint_id = $1', [id]);
      // the secret receivers hold now: a pending one (a rotation in its overlap) supersedes the current one
      const keep: Buffer = cur.rows[0].secret_next_enc ?? cur.rows[0].secret_enc;
      decryptSecret(keep, mk); // fail loudly (500) on a row the master key cannot read, before replacing anything
      const r = await tx.query(
        `UPDATE webhook_endpoints SET secret_enc = $3, secret_next_enc = $4, secret_rotated_at = now(),
                secret_overlap_until = CASE WHEN $5::int > 0 THEN now() + make_interval(secs => $5::int) END,
                version = version + 1, updated_at = now()
          WHERE tenant_id = $1 AND endpoint_id = $2 RETURNING ${COLS}, secret_overlap_until`,
        [tenantId, id, this.cfg.secretOverlapS > 0 ? keep : encryptSecret(secret, mk), this.cfg.secretOverlapS > 0 ? encryptSecret(secret, mk) : null, this.cfg.secretOverlapS],
      );
      const v = endpointView(r.rows[0]);
      await emit({ kind: 'endpoint', entityId: v.endpoint_id, entityVersion: v.version, entity: { ...v } });
      return { ...v, until: r.rows[0].secret_overlap_until as Date | null };
    });
    const { until, ...view } = result;
    return { ...view, secret, previous_secret_valid_until: until ? until.toISOString() : null, ...meta(events[events.length - 1]) };
  }

  async remove(tenantId: string, id: string, ifMatch: IfMatch, force: boolean): Promise<{ endpoint_id: string; deleted: true; disabled_rules: string[] } & WriteMeta> {
    const { result, events } = await this.writer.run(tenantId, async (ctx) => {
      const cur = await this.current(ctx.tx, tenantId, id, ifMatch);
      const users = await ctx.tx.query('SELECT rule_id FROM rules WHERE endpoint_id = $1 AND enabled AND deleted_at IS NULL ORDER BY rule_id', [id]);
      const ruleIds = users.rows.map((r) => r.rule_id as string);
      if (ruleIds.length > 0 && !force) {
        throw new ConflictException({ message: `endpoint ${id} is used by ${ruleIds.length} enabled rule(s); disable or re-point them, or DELETE with ?force=true to disable them`, rule_ids: ruleIds });
      }
      for (const ruleId of ruleIds) await this.disableRule(ctx, ruleId);
      await ctx.tx.query('UPDATE webhook_endpoints SET deleted_at = now(), enabled = false, version = version + 1, updated_at = now() WHERE endpoint_id = $1', [id]);
      await ctx.emit({ kind: 'endpoint', entityId: id, entityVersion: cur + 1, deleted: true });
      return ruleIds;
    });
    return { endpoint_id: id, deleted: true, disabled_rules: result, ...meta(events[events.length - 1]) };
  }

  /** Lock the endpoint row, 404 if absent, 412 on an If-Match mismatch; returns its version. */
  private async current(tx: PoolClient, tenantId: string, id: string, ifMatch: IfMatch): Promise<number> {
    const r = ENDPOINT_ID_RE.test(id)
      ? await tx.query('SELECT version FROM webhook_endpoints WHERE tenant_id = $1 AND endpoint_id = $2 AND deleted_at IS NULL FOR UPDATE', [tenantId, id])
      : { rows: [] };
    if (!r.rows[0]) throw new NotFoundException(`unknown endpoint ${id}`);
    const current = Number(r.rows[0].version);
    if (!ifMatchOk(ifMatch, current)) throw new PreconditionFailedException({ message: `If-Match does not match the current version ${current}`, current_version: current });
    return current;
  }

  private async disableRule(ctx: WriteCtx, ruleId: string) {
    const r = await ctx.tx.query(
      'UPDATE rules SET enabled = false, version = version + 1, updated_at = now() WHERE rule_id = $1 RETURNING rule_id, tenant_id, definition, enabled, version, created_at, updated_at',
      [ruleId],
    );
    const v = ruleView(r.rows[0]);
    await ctx.emit({ kind: 'rule', entityId: ruleId, entityVersion: v.version, entity: { ...v } });
  }
}

export const meta = (e: { eventId: string; outboxId: string; version: number }): WriteMeta => ({ event_id: e.eventId, outbox_id: e.outboxId, tenant_version: e.version });
