// Events through ingest-api for the end-to-end suites. ingest-api in dev authenticates with its static API_KEYS:
// the first real tenant there (seeded into Postgres too, so query-api and the ticket endpoint accept the same key).

import { randomUUID } from 'node:crypto';
import { stackSetting } from './stack.js';

export const INGEST_URL = process.env.INGEST_URL ?? 'http://localhost:8000';

export function ingestTenant(): { key: string; tenant: string } {
  const pairs = stackSetting('ingest-api', 'API_KEYS').split(',').map((p) => {
    const i = p.lastIndexOf(':');
    return { key: p.slice(0, i).trim(), tenant: p.slice(i + 1).trim() };
  });
  const pick = pairs.find((p) => p.tenant && !p.tenant.startsWith('__'));
  if (!pick) throw new Error('no tenant in ingest-api API_KEYS');
  return pick;
}

export async function postEvent(key: string, type: string, value: number, occurredAt = new Date()): Promise<void> {
  const r = await fetch(`${INGEST_URL}/v1/events`, {
    method: 'POST',
    headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json' },
    body: JSON.stringify({ event_id: randomUUID(), type, occurred_at: occurredAt.toISOString(), schema_version: 1, payload: { value } }),
  });
  if (r.status !== 202) throw new Error(`ingest ${r.status}`);
}
