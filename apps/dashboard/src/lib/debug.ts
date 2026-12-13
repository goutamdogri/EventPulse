// The dashboard's only logger: silent unless the page was opened with ?debug=1. Never pass it a key or a ticket.
const enabled = typeof window !== 'undefined' && new URLSearchParams(window.location.search).get('debug') === '1';

export function debug(...args: unknown[]): void {
  // oxlint-disable-next-line no-console
  if (enabled) console.debug('[ep]', ...args);
}
