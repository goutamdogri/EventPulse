// Test tenants and API keys through admin-api (:8020), as an operator would create them. Revoking a key there emits
// config.changed {kind: api_key, deleted: true}: the path the gateway's revocation listener reacts to.

import { randomBytes } from 'node:crypto';
import { stackSetting } from './stack.js';

export const ADMIN_URL = process.env.ADMIN_URL ?? 'http://localhost:8020';

export async function admin(method: string, path: string, body?: unknown, base = ADMIN_URL): Promise<{ status: number; body: any }> {
  const r = await fetch(`${base}${path}`, {
    method,
    headers: { authorization: `Bearer ${stackSetting('admin-api', 'ADMIN_API_KEY')}`, 'content-type': 'application/json', 'x-ep-operator': 'realtime-tests' },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  return { status: r.status, body: await r.json().catch(() => null) };
}

/** A new tenant (unique id per run). */
export async function createTenant(prefix = 'rt'): Promise<string> {
  const id = `${prefix}-${randomBytes(4).toString('hex')}`;
  const r = await admin('POST', '/v1/admin/tenants', { tenant_id: id, name: `realtime test ${id}` });
  if (r.status !== 201 && r.status !== 200) throw new Error(`create tenant ${id}: ${r.status} ${JSON.stringify(r.body)}`);
  return id;
}

export interface TestKey {
  key: string;
  keyHash: string;
}

export async function createKey(tenant: string, label = 'realtime-tests'): Promise<TestKey> {
  const r = await admin('POST', `/v1/admin/tenants/${tenant}/api-keys`, { label });
  if (r.status !== 201) throw new Error(`create key for ${tenant}: ${r.status} ${JSON.stringify(r.body)}`);
  return { key: r.body.api_key, keyHash: r.body.key_hash };
}

export async function revokeKey(tenant: string, keyHash: string): Promise<number> {
  return (await admin('DELETE', `/v1/admin/tenants/${tenant}/api-keys/${keyHash}`)).status;
}

/** Stage 9: a webhook endpoint of the tenant (through `base`: an admin-api whose SSRF settings accept the URL). */
export async function createEndpoint(tenant: string, url: string, base = ADMIN_URL): Promise<string> {
  const r = await admin('POST', `/v1/admin/tenants/${tenant}/endpoints`, { url }, base);
  if (r.status !== 201) throw new Error(`create endpoint for ${tenant}: ${r.status} ${JSON.stringify(r.body)}`);
  return r.body.endpoint_id;
}

/** Stage 9: an alert rule (packages/rules definition); returns its id. */
export async function createRule(tenant: string, def: Record<string, unknown>): Promise<string> {
  const r = await admin('POST', `/v1/admin/tenants/${tenant}/rules`, def);
  if (r.status !== 201) throw new Error(`create rule for ${tenant}: ${r.status} ${JSON.stringify(r.body)}`);
  return r.body.rule_id;
}

export async function deleteRule(tenant: string, ruleId: string): Promise<number> {
  const r = await fetch(`${ADMIN_URL}/v1/admin/tenants/${tenant}/rules/${ruleId}`, {
    method: 'DELETE',
    headers: { authorization: `Bearer ${stackSetting('admin-api', 'ADMIN_API_KEY')}`, 'x-ep-operator': 'realtime-tests' },
  });
  return r.status;
}

