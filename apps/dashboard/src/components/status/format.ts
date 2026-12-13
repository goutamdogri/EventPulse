// Formatting for ages and times shown by the status components.

/** "0.4 s", "8.2 s", "34 s", "4 min", "2 h". */
export function formatAge(s: number): string {
  if (s < 10) return `${s.toFixed(1)} s`;
  if (s < 60) return `${Math.round(s)} s`;
  if (s < 3600) return `${Math.floor(s / 60)} min`;
  return `${Math.floor(s / 3600)} h`;
}

/** A gateway-clock instant as the viewer's local wall time, "12:03:10". */
export function formatClock(gatewayMs: number, offsetMs: number): string {
  return new Date(gatewayMs - offsetMs).toLocaleTimeString([], { hour12: false });
}

/** "Reconnecting in 3 s". */
export function formatWait(ms: number): string {
  return ms < 1_000 ? 'in under a second' : `in ${Math.ceil(ms / 1000)} s`;
}
