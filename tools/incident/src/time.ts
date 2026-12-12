// Times on the command line: ISO 8601 ("2026-12-14T10:02:00Z", a date alone is midnight UTC), "now", or relative to
// now ("-90m", "-2h", "-1d"). Everything inside is epoch milliseconds; everything printed is UTC.
export function parseTime(s: string, now = Date.now()): number {
  if (s === 'now') return now;
  const rel = /^-(\d+)(s|m|h|d)$/.exec(s);
  if (rel) return now - Number(rel[1]) * { s: 1e3, m: 6e4, h: 36e5, d: 864e5 }[rel[2] as 's' | 'm' | 'h' | 'd'];
  const t = Date.parse(/^\d{4}-\d{2}-\d{2}$/.test(s) ? `${s}T00:00:00Z` : s);
  if (Number.isNaN(t)) throw new Error(`not a time: "${s}" (ISO 8601, now, or -90m / -2h / -1d)`);
  return t;
}
/** 2026-12-14 10:02:07 (UTC) */
export const fmt = (t: number) => new Date(t).toISOString().replace('T', ' ').replace(/\.\d+Z$/, '');
/** "1 h 05 min", "3 min 20 s", "42 s" */
export function dur(ms: number): string {
  const s = Math.round(ms / 1000);
  if (s < 60) return `${s} s`;
  if (s < 3600) return `${Math.floor(s / 60)} min${s % 60 ? ` ${String(s % 60).padStart(2, '0')} s` : ''}`;
  return `${Math.floor(s / 3600)} h ${String(Math.floor((s % 3600) / 60)).padStart(2, '0')} min`;
}
