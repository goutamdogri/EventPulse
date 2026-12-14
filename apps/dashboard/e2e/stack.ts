import { randomBytes, randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import type { BrowserContext, Page } from '@playwright/test';
import { REPO } from './perfKit';

// The running stack, for the dashboard's e2e specs (plan step 8): a fresh tenant and key per spec file (admin-api, as
// an operator creates them), events through the edge, the Query API, and pausing a service make up started.
//
// Needs: make up (with AUTH_SOURCE=postgres, as for make demo: keys created through admin-api must work at ingest),
// make edge-up, and the dashboard behind the edge (make dashboard-preview). Settings and keys come from process.env or
// the services' .env files (gitignored) and are never printed.

export const EDGE = process.env.DASHBOARD_URL ?? 'http://localhost:8080';
const ADMIN = process.env.ADMIN_URL ?? 'http://localhost:8020';
const RUN = resolve(REPO, '.run');

/** process.env wins, then services/<service>/.env. Throws with the variable's name only. */
export function setting(service: string, name: string): string {
  if (process.env[name]) return process.env[name]!;
  let text = '';
  try {
    text = readFileSync(resolve(REPO, 'services', service, '.env'), 'utf8');
  } catch {
    /* no file */
  }
  for (const line of text.split('\n')) {
    const m = /^([A-Z0-9_]+)=(.*)$/.exec(line.trim());
    if (m && m[1] === name && m[2]) return m[2].replace(/^["']|["']$/g, '');
  }
  throw new Error(`${name} is not set (env or services/${service}/.env)`);
}

async function admin(method: string, path: string, body?: unknown): Promise<{ status: number; body: any }> {
  const r = await fetch(`${ADMIN}${path}`, {
    method,
    headers: {
      authorization: `Bearer ${setting('admin-api', 'ADMIN_API_KEY')}`,
      'content-type': 'application/json',
      'x-ep-operator': 'dashboard-e2e',
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  return { status: r.status, body: await r.json().catch(() => null) };
}

export interface Tenant {
  id: string;
  key: string;
  keyHash: string;
}

/** A new tenant with one key: nothing else writes to it, so its counts are exactly what the spec sent. */
export async function freshTenant(prefix = 'ui'): Promise<Tenant> {
  const id = `${prefix}-${randomBytes(4).toString('hex')}`;
  const t = await admin('POST', '/v1/admin/tenants', { tenant_id: id, name: `dashboard e2e ${id}` });
  if (t.status !== 201 && t.status !== 200) throw new Error(`create tenant: ${t.status}`);
  const k = await admin('POST', `/v1/admin/tenants/${id}/api-keys`, { label: 'dashboard-e2e' });
  if (k.status !== 201) throw new Error(`create key: ${k.status}`);
  return { id, key: k.body.api_key, keyHash: k.body.key_hash };
}

export async function revokeKey(t: Tenant): Promise<number> {
  return (await admin('DELETE', `/v1/admin/tenants/${t.id}/api-keys/${t.keyHash}`)).status;
}

/** One event through the edge (ingest-api). */
export async function sendEvent(t: Tenant, type: string, occurredAt = Date.now()): Promise<number> {
  const r = await fetch(`${EDGE}/v1/events`, {
    method: 'POST',
    headers: { authorization: `Bearer ${t.key}`, 'content-type': 'application/json', 'idempotency-key': randomUUID() },
    body: JSON.stringify({
      event_id: randomUUID(),
      type,
      occurred_at: new Date(occurredAt).toISOString(),
      schema_version: 1,
      payload: { e2e: true },
    }),
  });
  return r.status;
}

/** A few events a second until stopped: keeps the tenant's current minute moving. */
export function startTraffic(t: Tenant, type: string, perS = 4): () => Promise<void> {
  let on = true;
  const loop = (async () => {
    while (on) {
      await Promise.all(Array.from({ length: perS }, () => sendEvent(t, type).catch(() => 0)));
      await new Promise((r) => setTimeout(r, 1_000));
    }
  })();
  return async () => {
    on = false;
    await loop;
  };
}

/** GET /v1/aggregates through the edge: count per window start (ms) for one type. */
export async function storedCounts(t: Tenant, type: string, from: number, to: number): Promise<Map<number, number>> {
  const q = new URLSearchParams({
    window: '1m',
    from: new Date(from).toISOString(),
    to: new Date(to).toISOString(),
    type,
  });
  const r = await fetch(`${EDGE}/v1/aggregates?${q}`, { headers: { authorization: `Bearer ${t.key}` } });
  if (r.status !== 200) throw new Error(`/v1/aggregates: ${r.status}`);
  const body = (await r.json()) as { rows: { type: string; window_start: string; cnt: number }[] };
  return new Map(body.rows.filter((x) => x.type === type).map((x) => [Date.parse(x.window_start), x.cnt]));
}

/**
 * Freeze (SIGSTOP) a process make up started, by its pid file in .run/ (processor, realtime-gateway-1, ...): it reads
 * and sends nothing and its sockets stay open, a dead peer. Every pause is undone by resumeAll, also on exit.
 */
const paused = new Set<number>();
function pidOf(name: string): number {
  const pid = Number(readFileSync(resolve(RUN, `${name}.pid`), 'utf8').trim());
  process.kill(pid, 0); // throws when it is not running
  return pid;
}
export function pause(name: string): void {
  const pid = pidOf(name);
  process.kill(pid, 'SIGSTOP');
  paused.add(pid);
}
export function resume(name: string): void {
  const pid = pidOf(name);
  process.kill(pid, 'SIGCONT');
  paused.delete(pid);
}
export function resumeAll(): void {
  for (const pid of paused) {
    try {
      process.kill(pid, 'SIGCONT');
    } catch {
      /* gone */
    }
  }
  paused.clear();
}
process.once('exit', resumeAll);

/** The gateways make up started (GW_INSTANCES, by their pid files). */
export function gateways(): string[] {
  const out: string[] = [];
  for (let n = 1; n <= 4; n++) {
    try {
      pidOf(`realtime-gateway-${n}`);
      out.push(`realtime-gateway-${n}`);
    } catch {
      /* not started */
    }
  }
  return out;
}

/** Signed in before the first script runs (the key in sessionStorage, never in the URL). */
export async function signIn(context: BrowserContext, key: string): Promise<void> {
  await context.addInitScript((k) => sessionStorage.setItem('ep.dashboard.apiKey', k), key);
}

/** Page errors and a marker that a reload would wipe: "no reload, no page error". */
export async function watchPage(page: Page): Promise<{ errors: string[]; reloaded: () => Promise<boolean> }> {
  const errors: string[] = [];
  page.on('pageerror', (e) => errors.push(e.message));
  await page.evaluate(() => ((window as unknown as { __e2e_marker: number }).__e2e_marker = 1));
  return {
    errors,
    reloaded: async () =>
      (await page.evaluate(() => (window as unknown as { __e2e_marker?: number }).__e2e_marker)) !== 1,
  };
}

/** The total strip's newest point: [x (gateway ms), y]. */
export async function totalProbe(page: Page): Promise<{ x: number | null; y: number | null; gap: boolean }> {
  const el = page.locator('[data-chart="total"]');
  const [x, y, gap] = await Promise.all([
    el.getAttribute('data-last-x'),
    el.getAttribute('data-last-y'),
    el.getAttribute('data-gap'),
  ]);
  return { x: x ? Number(x) : null, y: y ? Number(y) : null, gap: gap === 'true' };
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
