// The running stack's own settings, read from the services' .env files (local only, gitignored): the admin key to
// create test tenants and keys, the probe key, and the ticket key ring (to craft expired / foreign tickets). Values
// are never printed.

import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const ROOT = resolve(import.meta.dirname, '../../..');

export function serviceEnv(service: string): Record<string, string> {
  const out: Record<string, string> = {};
  let text = '';
  try {
    text = readFileSync(resolve(ROOT, 'services', service, '.env'), 'utf8');
  } catch {
    return out;
  }
  for (const line of text.split('\n')) {
    const m = /^([A-Z0-9_]+)=(.*)$/.exec(line.trim());
    if (m) out[m[1]] = m[2].replace(/^["']|["']$/g, '');
  }
  return out;
}

/** process.env wins, then services/<service>/.env. Throws with the variable name only. */
export function stackSetting(service: string, name: string): string {
  const v = process.env[name] || serviceEnv(service)[name];
  if (!v) throw new Error(`${name} is not set (env or services/${service}/.env)`);
  return v;
}
