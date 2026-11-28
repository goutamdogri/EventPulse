// Writes the golden event log of the Stage 4 stream suite (S4-F2):
//   node tests/stream/src/gen-fixture.ts [out=tests/stream/fixtures/golden-1.ndjson]
//
// Fixed seeds, so the file is reproducible, but it is COMMITTED: the golden tests replay a recorded log, and a later
// change to the generator must not silently change what they prove. 3 tenants x 600 events, 4 types, values that are
// multiples of 0.25 (exact sums), ~15% without a numeric value, 23:00 -> 01:00 UTC across midnight (minute, hour and
// day boundaries), received_at 0-5 s after occurred_at. Lines are in a shuffled (not time) order.
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { generateEvents, mulberry32 } from './fixtures.ts';

export const GOLDEN_TENANTS = ['golden_acme', 'golden_globex', 'golden|pipe'];

const out = process.argv[2] ?? resolve(import.meta.dirname, '../fixtures/golden-1.ndjson');
const events = GOLDEN_TENANTS.flatMap((tenant, i) => generateEvents({ tenant, n: 600, seed: 1000 + i, types: ['click', 'page.view', 'purchase', 'signup'] }));
const rand = mulberry32(99);
for (let i = events.length - 1; i > 0; i--) {
  const j = Math.floor(rand() * (i + 1));
  [events[i], events[j]] = [events[j], events[i]];
}
const lines = events.map((e) =>
  JSON.stringify({ event_id: e.eventId, tenant_id: e.tenantId, type: e.type, occurred_at: new Date(e.occurredAtMs).toISOString(), received_at: new Date(e.receivedAtMs).toISOString(), payload: e.payload }),
);
mkdirSync(dirname(out), { recursive: true });
writeFileSync(out, `${lines.join('\n')}\n`);
console.log(`wrote ${lines.length} events to ${out}`);
