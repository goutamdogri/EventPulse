// Step 10.1: the demo seed. Idempotent (safe to re-run): every call converges the admin API to the same state.
//
//   tenants    demo-acme, demo-globex (steady, generous limits: a spike is not rate limited), demo-noisy (a low
//              rate_per_s, so it hits 429 at once), and synthetic-0..N-1 (step 9's agg-flood data has no API keys of
//              its own: these let the dashboard open the synthetic tenants for the browser-smoothness shot)
//   keys       one per tenant, in .run/demo/keys.env (never committed: .run/ is ignored). A tenant that already has
//              a key there keeps it; --new-keys creates fresh ones (the old stay valid until revoked)
//   endpoint   one webhook endpoint per demo tenant on webhook-sim (WEBHOOK_URL, default http://localhost:8090/demo),
//              reused when one with that URL exists
//   rules      per demo tenant, by name (PUT when it exists, POST when not): "orders spike" fires during the spike
//              scene (count of order.created over the 1m window above SPIKE_THRESHOLD), "payment failures" stays OK
//
// The admin client is an interface: the CLI uses fetch against ADMIN_URL with ADMIN_API_KEY, the tests a fake.

export interface DemoTenant {
  id: string;
  /** the steady rate of the scenarios (events per second) */
  steadyRate: number;
  limits: { rate_per_s: number; burst: number };
  /** rules and an endpoint (not for synthetic tenants) */
  rules: boolean;
}

export const DEMO_TENANTS = ['demo-acme', 'demo-globex', 'demo-noisy'] as const;
export type DemoTenantId = (typeof DEMO_TENANTS)[number];

export interface SeedOptions {
  /** steady events/s of acme and globex (200) */
  steadyRate?: number;
  /** demo-noisy's limit (50/s): the noisy scene sends 20x it */
  noisyLimit?: number;
  /** order.created per 1m window above which "orders spike" fires (20,000: about 5x steady acme's 3,600) */
  spikeThreshold?: number;
  /** synthetic tenants given a key (3) */
  synthetic?: number;
  webhookUrl?: string;
}

export function demoTenants(o: SeedOptions = {}): DemoTenant[] {
  const steady = o.steadyRate ?? 200;
  const noisy = o.noisyLimit ?? 50;
  const out: DemoTenant[] = [
    // a 100x spike of steady (20,000/s) must be accepted: the spike scene shows conflation, not 429s
    { id: 'demo-acme', steadyRate: steady, limits: { rate_per_s: steady * 150, burst: steady * 150 }, rules: true },
    { id: 'demo-globex', steadyRate: steady, limits: { rate_per_s: steady * 5, burst: steady * 10 }, rules: true },
    { id: 'demo-noisy', steadyRate: noisy / 2, limits: { rate_per_s: noisy, burst: noisy }, rules: true },
  ];
  for (let i = 0; i < (o.synthetic ?? 3); i++) out.push({ id: `synthetic-${i}`, steadyRate: 0, limits: { rate_per_s: 10, burst: 10 }, rules: false });
  return out;
}

export function demoRules(endpointId: string, o: SeedOptions = {}) {
  const threshold = o.spikeThreshold ?? 20_000;
  return [
    {
      name: 'orders spike',
      metric: 'count',
      event_type: 'order.created',
      window: '1m',
      condition: { op: '>', value: threshold, clear_value: Math.round(threshold * 0.5) },
      for_windows: 1,
      clear_windows: 1,
      cooldown_s: 0,
      action: { type: 'webhook', endpoint_id: endpointId },
      severity: 'critical',
    },
    {
      name: 'payment failures',
      metric: 'count',
      event_type: 'payment.failed',
      window: '1m',
      condition: { op: '>', value: 5_000, clear_value: 2_500 },
      for_windows: 2,
      clear_windows: 1,
      cooldown_s: 60,
      action: { type: 'webhook', endpoint_id: endpointId },
      severity: 'warning',
    },
  ];
}

/** The admin API calls the seed makes (fetch in the CLI, a fake in the tests). */
export interface AdminClient {
  call(method: 'GET' | 'POST' | 'PUT', path: string, body?: unknown): Promise<{ status: number; body: any }>;
}

export const LIMIT_DEFAULTS = { max_payload_bytes: 4096, max_inflight: 64, action_rate_per_min: 60, action_concurrency: 4, max_rules: 100 };

export interface SeedResult {
  /** tenant -> API key (existing ones kept) */
  keys: Record<string, string>;
  created: { keys: string[]; endpoints: string[]; rules: string[] };
  updated: { rules: string[] };
}

const ok = (r: { status: number; body: any }, what: string) => {
  if (r.status >= 300) throw new Error(`${what}: HTTP ${r.status} ${JSON.stringify(r.body?.message ?? r.body).slice(0, 200)}`);
  return r.body;
};

export async function seed(admin: AdminClient, existingKeys: Record<string, string>, o: SeedOptions & { newKeys?: boolean } = {}): Promise<SeedResult> {
  const res: SeedResult = { keys: {}, created: { keys: [], endpoints: [], rules: [] }, updated: { rules: [] } };
  const url = o.webhookUrl ?? 'http://localhost:8090/demo';
  for (const t of demoTenants(o)) {
    // POST /tenants is idempotent (placed once by the ring, S6-F5)
    ok(await admin.call('POST', '/v1/admin/tenants', { tenant_id: t.id }), `tenant ${t.id}`);
    ok(await admin.call('PUT', `/v1/admin/tenants/${t.id}/limits`, { rate_per_s: t.limits.rate_per_s, burst: t.limits.burst, ...LIMIT_DEFAULTS }), `limits ${t.id}`);
    if (existingKeys[t.id] && !o.newKeys) res.keys[t.id] = existingKeys[t.id]!;
    else {
      res.keys[t.id] = ok(await admin.call('POST', `/v1/admin/tenants/${t.id}/api-keys`, { label: 'demo' }), `key ${t.id}`).api_key;
      res.created.keys.push(t.id);
    }
    if (!t.rules) continue;
    const eps = ok(await admin.call('GET', `/v1/admin/tenants/${t.id}/endpoints`), `endpoints ${t.id}`).endpoints as { endpoint_id: string; url: string }[];
    let ep = eps.find((e) => e.url === url)?.endpoint_id;
    if (!ep) {
      ep = ok(await admin.call('POST', `/v1/admin/tenants/${t.id}/endpoints`, { url, description: 'demo (webhook-sim)' }), `endpoint ${t.id}`).endpoint_id as string;
      res.created.endpoints.push(t.id);
    }
    const have = ok(await admin.call('GET', `/v1/admin/tenants/${t.id}/rules`), `rules ${t.id}`).rules as { rule_id: string; name: string }[];
    for (const rule of demoRules(ep, o)) {
      const id = have.find((r) => r.name === rule.name)?.rule_id;
      if (id) {
        ok(await admin.call('PUT', `/v1/admin/tenants/${t.id}/rules/${id}`, rule), `rule ${t.id}/${rule.name}`);
        res.updated.rules.push(`${t.id}/${rule.name}`);
      } else {
        ok(await admin.call('POST', `/v1/admin/tenants/${t.id}/rules`, rule), `rule ${t.id}/${rule.name}`);
        res.created.rules.push(`${t.id}/${rule.name}`);
      }
    }
  }
  return res;
}

// --- .run/demo/keys.env: KEY_<TENANT>=<api key>, one per line (tenant ids upper-cased, "-" -> "_") ---

export const keyVar = (tenant: string) => `KEY_${tenant.toUpperCase().replaceAll('-', '_')}`;

export function parseKeys(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const line of text.split('\n')) {
    const m = /^KEY_([A-Z0-9_]+)=(.+)$/.exec(line.trim());
    if (m) out[m[1]!.toLowerCase().replaceAll('_', '-')] = m[2]!;
  }
  return out;
}

export function formatKeys(keys: Record<string, string>): string {
  const lines = ['# tools/demo seed (step 10.1): one API key per demo tenant. Never commit (.run/ is ignored).'];
  for (const [t, k] of Object.entries(keys).sort()) lines.push(`${keyVar(t)}=${k}`);
  return lines.join('\n') + '\n';
}
