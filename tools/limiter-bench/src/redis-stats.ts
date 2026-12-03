// What the bench reads from Redis: INFO commandstats / cpu deltas and MEMORY USAGE of a tenant's keys.
import type { Redis } from '@eventpulse/redis';

/** Commands the bench itself sends (not part of the limiter's cost). */
const OWN = new Set(['info', 'memory|usage', 'memory', 'scan', 'ping', 'client|setname', 'client', 'hello', 'select', 'del', 'keys', 'script|load', 'script', 'command', 'command|docs']);

export interface CommandStats {
  /** calls per command (lower case, subcommands as `memory|usage`). */
  calls: Record<string, number>;
  cpuSeconds: number;
}

export function parseCommandStats(info: string): Record<string, number> {
  const out: Record<string, number> = {};
  for (const line of info.split(/\r?\n/)) {
    const m = line.match(/^cmdstat_([^:]+):calls=(\d+)/);
    if (m) out[m[1].toLowerCase()] = Number(m[2]);
  }
  return out;
}

export function parseCpu(info: string): number {
  const v = (k: string) => Number(info.match(new RegExp(`^${k}:([\\d.]+)`, 'm'))?.[1] ?? 0);
  return v('used_cpu_sys') + v('used_cpu_user');
}

export async function snapshot(redis: Redis): Promise<CommandStats> {
  const [cmd, cpu] = await Promise.all([redis.info('commandstats'), redis.info('cpu')]);
  return { calls: parseCommandStats(cmd), cpuSeconds: parseCpu(cpu) };
}

export interface CommandDelta {
  /** Script invocations (EVALSHA + EVAL) and every command, the ones scripts run inside included. */
  scripts: number;
  commands: number;
  byCommand: Record<string, number>;
  cpuSeconds: number;
}

export function delta(a: CommandStats, b: CommandStats): CommandDelta {
  const byCommand: Record<string, number> = {};
  let commands = 0;
  for (const [k, v] of Object.entries(b.calls)) {
    const d = v - (a.calls[k] ?? 0);
    if (d <= 0 || OWN.has(k)) continue;
    byCommand[k] = d;
    commands += d;
  }
  return { scripts: (byCommand.evalsha ?? 0) + (byCommand.eval ?? 0), commands, byCommand, cpuSeconds: Number((b.cpuSeconds - a.cpuSeconds).toFixed(4)) };
}

/** Average bytes of all keys of a sample of tenants (MEMORY USAGE, SCAN by the tenant's hash tag). */
export async function memoryPerTenant(redis: Redis, tenants: readonly string[], sample = 50): Promise<{ bytes: number; keys: number; sampled: number }> {
  const pick = tenants.slice(0, sample);
  let bytes = 0;
  let keys = 0;
  for (const t of pick) {
    let cursor = '0';
    do {
      const [next, found] = await redis.scan(cursor, 'MATCH', `rl:*\\{${t}\\}*`, 'COUNT', 1_000);
      cursor = next;
      for (const k of found) {
        keys++;
        bytes += Number((await redis.memory('USAGE', k)) ?? 0);
      }
    } while (cursor !== '0');
  }
  return { bytes: pick.length ? Math.round(bytes / pick.length) : 0, keys: pick.length ? Number((keys / pick.length).toFixed(2)) : 0, sampled: pick.length };
}
