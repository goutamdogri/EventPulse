// S5-F6 against the Postgres test database: every admin write is ONE transaction with exactly one outbox row per
// announced change, the event's version is tenants.config_version, If-Match / limits / references are enforced,
// a failure before COMMIT leaves nothing behind, and secrets are returned once.
import { DirectoryService } from '../src/directory/directory.service.js';
import { randomUUID } from 'node:crypto';
import { Test } from '@nestjs/testing';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { Pool } from 'pg';
import request from 'supertest';
import { decryptSecret, parseMasterKey } from '@eventpulse/webhook-signing';
import { AppModule } from '../src/app.module.js';
import { configureApp } from '../src/bootstrap.js';
import { ConfigSerdeService } from '../src/tenant-config/config-serde.service.js';

const AUTH = `Bearer ${process.env.ADMIN_API_KEY}`;
const TOPIC = process.env.CONFIG_TOPIC!;

const rule = (endpointId: string, o: Record<string, unknown> = {}) => ({
  name: 'too many errors',
  metric: 'count',
  event_type: 'error',
  window: '1m',
  condition: { op: '>', value: 100 },
  action: { type: 'webhook', endpoint_id: endpointId },
  ...o,
});
const LIMITS = { rate_per_s: 50, burst: 100, max_payload_bytes: 32768, max_inflight: 16, action_rate_per_min: 30, action_concurrency: 2, max_rules: 2 };

describe('admin writes: transaction + outbox (S5-F6)', () => {
  let app: NestExpressApplication;
  let pool: Pool;
  let serde: ConfigSerdeService;
  const tenants: string[] = [];
  const http = () => request(app.getHttpServer());
  const base = (t: string) => `/v1/admin/tenants/${t}`;

  async function newTenant(): Promise<string> {
    const t = `int_${randomUUID().slice(0, 8)}`;
    // S6-F5: placed on s1 (the core database this suite reads directly); every shard is covered by tests/sharding routing
    await app.get(DirectoryService).store?.placeTenant(t, 's1', 'int-test');
    await pool.query('INSERT INTO tenants (tenant_id, name) VALUES ($1, $1)', [t]);
    tenants.push(t);
    return t;
  }
  const outbox = async (t: string) => (await pool.query('SELECT * FROM outbox WHERE aggregate_id = $1 AND topic = $2 ORDER BY id', [t, TOPIC])).rows;
  const tenantVersion = async (t: string) => Number((await pool.query('SELECT config_version FROM tenants WHERE tenant_id = $1', [t])).rows[0].config_version);
  const decode = (row: { payload: Buffer }) => serde.serde.decode(row.payload);

  async function endpoint(t: string, o: Record<string, unknown> = {}) {
    const r = await http().post(`${base(t)}/endpoints`).set('Authorization', AUTH).send({ url: 'http://127.0.0.1:9/hook', ...o }).expect(201);
    return r.body;
  }

  beforeAll(async () => {
    pool = new Pool({ connectionString: process.env.DATABASE_URL });
    const mod = await Test.createTestingModule({ imports: [AppModule] }).compile();
    app = mod.createNestApplication<NestExpressApplication>({ bodyParser: false });
    configureApp(app);
    await app.init();
    serde = app.get(ConfigSerdeService);
    expect(serde.serde.ready).toBe(true);
  });

  afterEach(async () => {
    await http().delete('/debug/faults').set('Authorization', AUTH);
  });

  afterAll(async () => {
    if (pool && tenants.length) {
      await pool.query('DELETE FROM outbox WHERE topic = $1', [TOPIC]);
      for (const sql of ['DELETE FROM webhook_security_audit', 'DELETE FROM rules', 'DELETE FROM webhook_endpoints', 'DELETE FROM api_keys', 'DELETE FROM tenant_limits', 'DELETE FROM tenant_config', 'DELETE FROM tenants']) {
        await pool.query(`${sql} WHERE tenant_id = ANY($1)`, [tenants]);
      }
    }
    await app?.close();
    await pool?.end();
  });

  it('config PUT: one outbox row, kind tenant_config, version = tenants.config_version, full snapshot', async () => {
    const t = await newTenant();
    const r = await http().put(`${base(t)}/config`).set('Authorization', AUTH).send({ config: { retention_days: 7 } }).expect(200);
    expect(r.headers.etag).toBe('"1"');
    const rows = await outbox(t);
    expect(rows).toHaveLength(1);
    expect(rows[0].headers).toMatchObject({ kind: 'tenant_config', version: '1' });
    const ev = await decode(rows[0]);
    expect(ev).toMatchObject({ tenantId: t, version: 1, kind: 'tenant_config', entityVersion: 1, config: { retention_days: 7 }, endpointIds: [] });
    expect(ev.limits).toMatchObject({ rate_per_s: 100, source: 'default' });
    expect(await tenantVersion(t)).toBe(1);
  });

  it('config: rate_limit_per_s is a 400 that points at /limits', async () => {
    const t = await newTenant();
    const r = await http().put(`${base(t)}/config`).set('Authorization', AUTH).send({ config: { rate_limit_per_s: 5 } }).expect(400);
    expect(JSON.stringify(r.body)).toContain('/limits');
    expect(await outbox(t)).toHaveLength(0);
  });

  it('limits: GET defaults, PUT with If-Match, 412 on a stale one, DELETE back to defaults; event carries the effective limits', async () => {
    const t = await newTenant();
    const g = await http().get(`${base(t)}/limits`).set('Authorization', AUTH).expect(200);
    expect(g.body).toMatchObject({ source: 'default', version: 0, limits: { rate_per_s: 100, burst: 200 } });
    expect(g.headers.etag).toBe('"0"');

    const p = await http().put(`${base(t)}/limits`).set('Authorization', AUTH).set('If-Match', '"0"').send(LIMITS).expect(200);
    expect(p.body).toMatchObject({ source: 'row', version: 1, limits: LIMITS });
    await http().put(`${base(t)}/limits`).set('Authorization', AUTH).set('If-Match', '"0"').send(LIMITS).expect(412);

    const rows = await outbox(t);
    expect(rows).toHaveLength(1);
    const ev = await decode(rows[0]);
    expect(ev).toMatchObject({ kind: 'limits', version: 1, entityVersion: 1, limits: { ...LIMITS, source: 'row' } });

    const d = await http().delete(`${base(t)}/limits`).set('Authorization', AUTH).set('If-Match', '"1"').expect(200);
    expect(d.body).toMatchObject({ source: 'default', version: 0 });
    const ev2 = await decode((await outbox(t))[1]);
    expect(ev2).toMatchObject({ kind: 'limits', version: 2, limits: { rate_per_s: 100, source: 'default' } });
  });

  it('limits: validation errors list every field; burst < rate and payload above the ceiling are rejected', async () => {
    const t = await newTenant();
    const r = await http().put(`${base(t)}/limits`).set('Authorization', AUTH).send({ ...LIMITS, burst: 10, max_payload_bytes: 70000, extra: 1 }).expect(400);
    expect(r.body.errors.map((e: { path: string }) => e.path).sort()).toEqual(['extra']);
    const r2 = await http().put(`${base(t)}/limits`).set('Authorization', AUTH).send({ ...LIMITS, burst: 10, max_payload_bytes: 70000 }).expect(400);
    expect(r2.body.errors.map((e: { path: string }) => e.path).sort()).toEqual(['burst', 'max_payload_bytes']);
    expect(await outbox(t)).toHaveLength(0);
  });

  it('endpoint create: secret returned once, stored encrypted, never in GET or the event', async () => {
    const t = await newTenant();
    const e = await endpoint(t, { description: 'ops' });
    expect(e.secret).toMatch(/^whsec_/);
    expect(e.endpoint_id).toMatch(/^e_/);
    const row = (await pool.query('SELECT secret_enc FROM webhook_endpoints WHERE endpoint_id = $1', [e.endpoint_id])).rows[0];
    expect(decryptSecret(row.secret_enc, parseMasterKey(process.env.WEBHOOK_SECRET_KEY))).toBe(e.secret);

    const g = await http().get(`${base(t)}/endpoints/${e.endpoint_id}`).set('Authorization', AUTH).expect(200);
    expect(g.body).not.toHaveProperty('secret');
    expect(JSON.stringify(g.body)).not.toContain(e.secret);
    const rows = await outbox(t);
    expect(rows).toHaveLength(1);
    expect(rows[0].payload.includes(Buffer.from(e.secret))).toBe(false);
    const ev = await decode(rows[0]);
    expect(ev).toMatchObject({ kind: 'endpoint', entityId: e.endpoint_id, endpointIds: [e.endpoint_id] });
    expect(ev.entity).not.toHaveProperty('secret');
  });

  it('endpoint: https required unless allowed, no credentials in the URL', async () => {
    const t = await newTenant();
    const r = await http().post(`${base(t)}/endpoints`).set('Authorization', AUTH).send({ url: 'ftp://x/y' }).expect(400);
    expect(r.body.errors[0].path).toBe('url');
    await http().post(`${base(t)}/endpoints`).set('Authorization', AUTH).send({ url: 'https://u:p@x.example/y' }).expect(400);
    await http().post(`${base(t)}/endpoints`).set('Authorization', AUTH).send({ url: 'https://x.example/y', max_concurrency: 99 }).expect(400);
  });

  it('S5-F9: blocked destinations are 400 blocked_destination with an audit row and a metric; nothing written', async () => {
    const t = await newTenant();
    const cases: [string, string, string[]][] = [
      ['https://10.0.0.5/h', 'private', ['10.0.0.5']],
      ['https://169.254.169.254/latest/meta-data', 'metadata', ['169.254.169.254']],
      ['https://[::1]/h', 'loopback', ['::1']],
      ['https://2852039166/h', 'metadata', ['169.254.169.254']], // decimal form of 169.254.169.254
      ['https://private.example.test/h', 'private', ['192.168.1.10']], // the host resolves to a private address
      ['https://mixed.example.test/h', 'private', ['93.184.216.34', '10.1.2.3']], // one bad address is enough
      ['https://nx.invalid/h', 'unresolvable', []],
      ['https://localhost/h', 'blocked_name', []],
    ];
    for (const [url, reason, ips] of cases) {
      const r = await http().post(`${base(t)}/endpoints`).set('Authorization', AUTH).send({ url }).expect(400);
      expect(r.body, url).toMatchObject({ error: 'blocked_destination', reason });
      const a = (await pool.query('SELECT * FROM webhook_security_audit WHERE tenant_id = $1 ORDER BY id DESC LIMIT 1', [t])).rows[0];
      expect(a, url).toMatchObject({ stage: 'register', reason, resolved_ips: ips, endpoint_id: null });
    }
    expect((await pool.query('SELECT count(*)::int AS n FROM webhook_endpoints WHERE tenant_id = $1', [t])).rows[0].n).toBe(0);
    expect(await outbox(t)).toHaveLength(0);
    // a PUT to a blocked URL is refused too, with the endpoint id in the audit row
    const e = await endpoint(t, { url: 'https://public.example.test/h' });
    await http().put(`${base(t)}/endpoints/${e.endpoint_id}`).set('Authorization', AUTH).send({ url: 'https://10.0.0.5/h' }).expect(400);
    const a = (await pool.query('SELECT endpoint_id, reason FROM webhook_security_audit WHERE tenant_id = $1 ORDER BY id DESC LIMIT 1', [t])).rows[0];
    expect(a).toEqual({ endpoint_id: e.endpoint_id, reason: 'private' });
    const m = await http().get('/metrics').expect(200);
    expect(m.text).toMatch(/ep_webhook_ssrf_blocked_total\{stage="register",reason="metadata"\} [1-9]/);
  });

  it('S5-F9: rotate-secret returns the new secret once; both are stored during the overlap; a second rotation drops the oldest', async () => {
    const t = await newTenant();
    const mk = parseMasterKey(process.env.WEBHOOK_SECRET_KEY);
    const e = await endpoint(t);
    const before = (await outbox(t)).length;
    const r = await http().post(`${base(t)}/endpoints/${e.endpoint_id}/rotate-secret`).set('Authorization', AUTH).set('If-Match', '"1"').expect(200);
    expect(r.body.secret).toMatch(/^whsec_/);
    expect(r.body.secret).not.toBe(e.secret);
    expect(r.body.version).toBe(2);
    expect(r.headers['cache-control']).toBe('no-store');
    const until = Date.parse(r.body.previous_secret_valid_until);
    expect(until - Date.now()).toBeGreaterThan(3_500_000); // WEBHOOK_SECRET_OVERLAP_S = 3600 in this suite
    const row = async () => (await pool.query('SELECT secret_enc, secret_next_enc, secret_rotated_at, secret_overlap_until FROM webhook_endpoints WHERE endpoint_id = $1', [e.endpoint_id])).rows[0];
    let x = await row();
    expect(decryptSecret(x.secret_enc, mk)).toBe(e.secret);
    expect(decryptSecret(x.secret_next_enc, mk)).toBe(r.body.secret);
    expect(x.secret_rotated_at).toBeInstanceOf(Date);
    expect((await outbox(t)).length).toBe(before + 1); // config.changed: the notifiers reload the endpoint
    const g = await http().get(`${base(t)}/endpoints/${e.endpoint_id}`).set('Authorization', AUTH).expect(200);
    expect(JSON.stringify(g.body)).not.toContain(r.body.secret);
    await http().post(`${base(t)}/endpoints/${e.endpoint_id}/rotate-secret`).set('Authorization', AUTH).set('If-Match', '"1"').expect(412);
    const r2 = await http().post(`${base(t)}/endpoints/${e.endpoint_id}/rotate-secret`).set('Authorization', AUTH).expect(200);
    x = await row();
    expect(decryptSecret(x.secret_enc, mk)).toBe(r.body.secret); // the pending one became current, the first one is gone
    expect(decryptSecret(x.secret_next_enc, mk)).toBe(r2.body.secret);
    await http().post(`${base(t)}/endpoints/e_00000000000000000000000000/rotate-secret`).set('Authorization', AUTH).expect(404);
  });

  it('rules: create, list, PATCH, PUT with If-Match, delete; each write one event with the rule', async () => {
    const t = await newTenant();
    const e = await endpoint(t);
    const c = await http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(e.endpoint_id)).expect(201);
    expect(c.body).toMatchObject({ rule_id: expect.stringMatching(/^r_/), enabled: true, version: 1, condition: { op: '>', value: 100, clear_value: 100 } });
    expect(c.headers.location).toBe(`/v1/admin/tenants/${t}/rules/${c.body.rule_id}`);
    const id = c.body.rule_id;

    const p = await http().patch(`${base(t)}/rules/${id}`).set('Authorization', AUTH).set('If-Match', '"1"').send({ enabled: false }).expect(200);
    expect(p.body).toMatchObject({ enabled: false, version: 2 });
    expect((await http().get(`${base(t)}/rules?enabled=true`).set('Authorization', AUTH).expect(200)).body.rules).toHaveLength(0);
    await http().put(`${base(t)}/rules/${id}`).set('Authorization', AUTH).set('If-Match', '"1"').send(rule(e.endpoint_id)).expect(412);
    const u = await http().put(`${base(t)}/rules/${id}`).set('Authorization', AUTH).set('If-Match', '"2"').send({ ...rule(e.endpoint_id, { severity: 'critical' }), enabled: true }).expect(200);
    expect(u.body).toMatchObject({ severity: 'critical', enabled: true, version: 3 });
    await http().delete(`${base(t)}/rules/${id}`).set('Authorization', AUTH).expect(200);
    await http().get(`${base(t)}/rules/${id}`).set('Authorization', AUTH).expect(404);

    const evs = await Promise.all((await outbox(t)).map(decode));
    expect(evs.map((x) => [x.kind, x.version, x.entityVersion, x.deleted])).toEqual([
      ['endpoint', 1, 1, false],
      ['rule', 2, 1, false],
      ['rule', 3, 2, false],
      ['rule', 4, 3, false],
      ['rule', 5, 4, true],
    ]);
    expect(evs[3].entity).toMatchObject({ rule_id: id, severity: 'critical' });
    expect(evs[4].entity).toBeNull();
  });

  it('rules: bad definition, foreign / disabled endpoint, and max_rules are rejected without an event', async () => {
    const t = await newTenant();
    const other = await newTenant();
    const e = await endpoint(t);
    const foreign = await endpoint(other);
    const before = (await outbox(t)).length;
    const bad = await http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(e.endpoint_id, { window: '2m', bogus: 1 })).expect(400);
    expect(bad.body.errors.map((x: { path: string }) => x.path).sort()).toEqual(['bogus', 'window']);
    const f = await http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(foreign.endpoint_id)).expect(400);
    expect(f.body.errors[0].path).toBe('action.endpoint_id');

    await http().put(`${base(t)}/limits`).set('Authorization', AUTH).send(LIMITS).expect(200); // max_rules 2
    await http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(e.endpoint_id)).expect(201);
    await http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(e.endpoint_id)).expect(201);
    const full = await http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(e.endpoint_id)).expect(409);
    expect(full.body.max_rules).toBe(2);
    expect((await outbox(t)).length).toBe(before + 3);

    // A deleted rule frees its slot; a disabled endpoint is still refused.
    const first = (await http().get(`${base(t)}/rules`).set('Authorization', AUTH)).body.rules[0];
    await http().delete(`${base(t)}/rules/${first.rule_id}`).set('Authorization', AUTH).expect(200);
    const d = await endpoint(t, { enabled: false });
    const dis = await http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(d.endpoint_id)).expect(400);
    expect(dis.body.errors[0]).toMatchObject({ path: 'action.endpoint_id', message: expect.stringContaining('disabled') });
    await http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(e.endpoint_id)).expect(201);
  });

  it('endpoint delete: 409 while enabled rules use it; ?force=true disables them in the same transaction', async () => {
    const t = await newTenant();
    const e = await endpoint(t);
    const r1 = (await http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(e.endpoint_id)).expect(201)).body;
    const c = await http().delete(`${base(t)}/endpoints/${e.endpoint_id}`).set('Authorization', AUTH).expect(409);
    expect(c.body.rule_ids).toEqual([r1.rule_id]);
    const n = (await outbox(t)).length;

    const d = await http().delete(`${base(t)}/endpoints/${e.endpoint_id}?force=true`).set('Authorization', AUTH).expect(200);
    expect(d.body).toMatchObject({ deleted: true, disabled_rules: [r1.rule_id] });
    const evs = await Promise.all((await outbox(t)).slice(n).map(decode));
    expect(evs.map((x) => [x.kind, x.entityId, x.deleted])).toEqual([
      ['rule', r1.rule_id, false],
      ['endpoint', e.endpoint_id, true],
    ]);
    expect(evs[0].entity).toMatchObject({ enabled: false });
    expect(evs[1].endpointIds).toEqual([]);
    await http().get(`${base(t)}/endpoints/${e.endpoint_id}`).set('Authorization', AUTH).expect(404);
  });

  it('api keys: created once (only the hash stored), revoked with a deleted event, revoke again is a no-op', async () => {
    const t = await newTenant();
    const c = await http().post(`${base(t)}/api-keys`).set('Authorization', AUTH).send({ label: 'ci' }).expect(201);
    expect(c.body.api_key).toMatch(/^epk_/);
    const list = await http().get(`${base(t)}/api-keys`).set('Authorization', AUTH).expect(200);
    expect(JSON.stringify(list.body)).not.toContain(c.body.api_key);
    await http().delete(`${base(t)}/api-keys/${c.body.key_hash}`).set('Authorization', AUTH).expect(200);
    await http().delete(`${base(t)}/api-keys/${c.body.key_hash}`).set('Authorization', AUTH).expect(200);
    const evs = await Promise.all((await outbox(t)).map(decode));
    expect(evs.map((x) => [x.kind, x.entityId, x.deleted])).toEqual([
      ['api_key', c.body.key_hash, false],
      ['api_key', c.body.key_hash, true],
    ]);
  });

  it('an error after the write and before COMMIT leaves nothing: no row, no outbox row, no version', async () => {
    const t = await newTenant();
    const e = await endpoint(t);
    const v = await tenantVersion(t);
    const n = (await outbox(t)).length;
    await http().post('/debug/faults').set('Authorization', AUTH).send({ errors: 'admin:after-update-before-commit=XX000x*' }).expect((r) => expect(r.status).toBeLessThan(300));
    await http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(e.endpoint_id)).expect((r) => expect(r.status).toBeGreaterThanOrEqual(500));
    await http().put(`${base(t)}/limits`).set('Authorization', AUTH).send(LIMITS).expect((r) => expect(r.status).toBeGreaterThanOrEqual(500));
    await http().put(`${base(t)}/config`).set('Authorization', AUTH).send({ config: { paused: true } }).expect((r) => expect(r.status).toBeGreaterThanOrEqual(500));
    expect(await tenantVersion(t)).toBe(v);
    expect((await outbox(t)).length).toBe(n);
    expect((await pool.query('SELECT count(*)::int AS n FROM rules WHERE tenant_id = $1', [t])).rows[0].n).toBe(0);
    expect((await pool.query('SELECT count(*)::int AS n FROM tenant_limits WHERE tenant_id = $1', [t])).rows[0].n).toBe(0);
  });

  it('concurrent writes of every kind: versions 1..N without gaps or duplicates, one outbox row each', async () => {
    const t = await newTenant();
    const e = await endpoint(t);
    const N = 24;
    const writes = Array.from({ length: N }, (_, i) => {
      if (i % 3 === 0) return http().put(`${base(t)}/config`).set('Authorization', AUTH).send({ config: { retention_days: i + 1 } });
      if (i % 3 === 1) return http().put(`${base(t)}/limits`).set('Authorization', AUTH).send({ ...LIMITS, max_rules: 100, rate_per_s: i + 1, burst: 2 * (i + 1) });
      return http().post(`${base(t)}/rules`).set('Authorization', AUTH).send(rule(e.endpoint_id));
    });
    const res = await Promise.all(writes);
    expect(res.map((r) => r.status).filter((s) => s >= 300)).toEqual([]);
    const evs = await Promise.all((await outbox(t)).map(decode));
    expect(evs).toHaveLength(N + 1);
    expect(evs.map((x) => x.version)).toEqual(Array.from({ length: N + 1 }, (_, i) => i + 1));
    expect(await tenantVersion(t)).toBe(N + 1);
    // The last event's snapshot is the final state.
    const last = evs[N];
    const cfg = (await http().get(`${base(t)}/config`).set('Authorization', AUTH)).body;
    const lim = (await http().get(`${base(t)}/limits`).set('Authorization', AUTH)).body;
    expect(last.config).toEqual(cfg.config);
    expect(last.limits).toMatchObject(lim.limits);
  });

  it('unknown tenant: 404 for every kind, nothing written', async () => {
    const t = `nope_${randomUUID().slice(0, 8)}`;
    await http().put(`${base(t)}/limits`).set('Authorization', AUTH).send(LIMITS).expect(404);
    await http().post(`${base(t)}/endpoints`).set('Authorization', AUTH).send({ url: 'https://x.example/h' }).expect(404);
    await http().post(`${base(t)}/api-keys`).set('Authorization', AUTH).send({}).expect(404);
    await http().get(`${base(t)}/rules`).set('Authorization', AUTH).expect(404);
  });

  it('metrics: ep_admin_writes_total by kind and outcome', async () => {
    const m = await http().get('/metrics').expect(200);
    expect(m.text).toMatch(/ep_admin_writes_total\{kind="rule",outcome="ok"\} [1-9]/);
    expect(m.text).toMatch(/ep_admin_writes_total\{kind="limits",outcome="precondition_failed"\} [1-9]/);
    expect(m.text).toMatch(/ep_admin_writes_total\{kind="rule",outcome="conflict"\} [1-9]/);
  });
});
