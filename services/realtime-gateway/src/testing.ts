// Test kit for the gateway's own specs: an in-process gateway with an in-memory ticket store and a key ring.
import { randomBytes } from 'node:crypto';
import { parseKeyRing, signTicket } from '@eventpulse/realtime-ticket';
import type { SignInput } from '@eventpulse/realtime-ticket';
import { MemoryReplayGuard } from './auth/replay-guard.js';
import { loadConfig } from './config.js';
import { Gateway } from './gateway.js';
import { createLogger } from './log.js';

export const TEST_KEYS = `t1:${randomBytes(32).toString('base64')}`;
export const TEST_RING = parseKeyRing(TEST_KEYS);
export const TEST_KH = '0123456789abcdef';

export function testEnv(env: Record<string, string> = {}): Record<string, string> {
  return { PORT: '0', GW_INSTANCE_ID: 'gw-test', REALTIME_TICKET_KEYS: TEST_KEYS, GW_REVOCATION: 'off', GW_DRAIN_GRACE_MS: '0', GW_DRAIN_MS: '0', ...env };
}

export function testGateway(env: Record<string, string> = {}, lines: string[] = [], fetchFn?: typeof fetch) {
  const replay = new MemoryReplayGuard();
  const log = createLogger('test', 'debug', (l) => lines.push(l));
  const gw = new Gateway(loadConfig(testEnv(env)), log, { replay, fetch: fetchFn });
  return { gw, replay, lines };
}

export const ticketFor = (tenant = 'acme', o: Partial<SignInput> = {}) => signTicket(TEST_RING, { tenant, kh: TEST_KH, ttlS: 30, ...o }).token;
