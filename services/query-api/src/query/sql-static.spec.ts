// S4-F8 static guard: every SQL file the query API runs names the tenant as the FIRST predicate of its innermost WHERE
// (tenant_id = {tenant:String}), so the sorting key prunes on it, and takes no tenant from anywhere else.
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { queriesDir } from '@eventpulse/agg-queries';

const FILES = ['path_b/windows.sql', 'path_b/top_types.sql', 'path_b/watermark.sql', 'path_b/types.sql', 'path_a/tumbling.sql', 'path_a/sliding.sql', 'path_a/top_types.sql', 'raw/event_by_id.sql', 'raw/events_page.sql'];
const strip = (s: string) => s.replace(/--.*$/gm, '');

describe('query-api SQL', () => {
  it.each(FILES)('%s: every WHERE starts with tenant_id = {tenant:String}', (f) => {
    const sql = strip(readFileSync(resolve(queriesDir(), f), 'utf8'));
    const wheres = [...sql.matchAll(/\bWHERE\s+([^\n]+)/g)].map((m) => m[1].trim());
    expect(wheres.length).toBeGreaterThan(0);
    // The outer WHERE of path_a/sliding.sql filters the fanned-out window starts of an inner, tenant-scoped query.
    const inner = wheres.filter((w) => !/^s >= /.test(w));
    for (const w of inner) expect(w, f).toMatch(/^tenant_id = \{tenant:String\}/);
    expect(sql).not.toMatch(/\$\{/);
  });
});
