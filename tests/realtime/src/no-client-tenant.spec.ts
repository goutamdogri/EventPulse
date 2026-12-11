// S9-F5 static check (plan step 1.10): the gateway never takes a tenant from the client. The tenant of a session is
// the verified ticket's `tid`, and nothing a client sends (frame fields, query parameters, headers) is read as one.
// A grep over the gateway's source, so a later step cannot quietly add such a path.

import { readFileSync, readdirSync, statSync } from 'node:fs';
import { join, resolve } from 'node:path';

const SRC = resolve(import.meta.dirname, '../../../services/realtime-gateway/src');

function files(dir: string): string[] {
  return readdirSync(dir).flatMap((n) => {
    const p = join(dir, n);
    if (statSync(p).isDirectory()) return files(p);
    return p.endsWith('.ts') && !p.endsWith('.spec.ts') && !p.endsWith('testing.ts') ? [p] : [];
  });
}

const sources = files(SRC).map((p) => ({ p: p.slice(SRC.length + 1), text: readFileSync(p, 'utf8') }));

describe('no client-supplied tenant in the gateway', () => {
  it('finds the gateway source', () => {
    expect(sources.map((s) => s.p)).toEqual(expect.arrayContaining(['gateway.ts', 'auth/handshake.ts', 'core/frames.ts']));
  });

  it('no query parameter or header named like a tenant is read', () => {
    for (const { p, text } of sources) {
      expect([p, text.match(/searchParams\.get\(\s*['"](tenant|tenant_id|tenantId|tid)['"]/g)]).toEqual([p, null]);
      expect([p, text.match(/headers\[\s*['"]x-?(ep-)?tenant/gi)]).toEqual([p, null]);
      expect([p, text.match(/header\(\s*req\s*,\s*['"]x-?(ep-)?tenant/gi)]).toEqual([p, null]);
    }
  });

  it('no client frame / subscription field is read as a tenant', () => {
    for (const { p, text } of sources) {
      expect([p, text.match(/\b(f|frame|msg|message|spec|sub|subscription|data|body|raw)\??\.(tenant|tenant_id|tenantId|tid)\b/g)]).toEqual([p, null]);
    }
  });

  it('a session tenant is created from the ticket claims only', () => {
    const creations = sources.flatMap(({ p, text }) => [...text.matchAll(/new Session\(\{([^}]*)\}/g)].map((m) => ({ p, args: m[1] })));
    expect(creations.length).toBeGreaterThanOrEqual(2); // WS and SSE
    for (const c of creations) expect(c.args).toMatch(/tenant:\s*a\.claims\.tid\b/);
  });
});
