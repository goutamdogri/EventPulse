// Test tenants and API keys through admin-api (:8020), as an operator would create them. Revoking a key there emits
// config.changed {kind: api_key, deleted: true}: the path the gateway's revocation listener reacts to.

import { randomBytes } from 'node:crypto';
import { stackSetting } from './stack.js';

export const ADMIN_URL = process.env.ADMIN_URL ?? 'http://localhost:8020';

async function admin(method: string, path: string, body?: unknown): Promise<{ status: number; body: any }> {
  const r = await fetch(`${ADMIN_URL}${path}`, {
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
