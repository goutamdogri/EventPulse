// Ids of admin entities (S5-F6): prefix + ULID (26 Crockford base32 chars, time-sortable).
//   r_<ulid>  rule        e_<ulid>  webhook endpoint
// The database CHECK constraints (0013) use the same patterns.
import { randomBytes } from 'node:crypto';

const CROCKFORD = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';

/** ULID: 48-bit millisecond time (10 chars) + 80 random bits (16 chars). */
export function ulid(now = Date.now(), random: Buffer = randomBytes(10)): string {
  if (!Number.isInteger(now) || now < 0 || now > 2 ** 48 - 1) throw new Error(`ulid: bad time ${now}`);
  let time = '';
  let t = now;
  for (let i = 0; i < 10; i++) {
    time = CROCKFORD[t % 32] + time;
    t = Math.floor(t / 32);
  }
  let bits = 0n;
  for (const b of random.subarray(0, 10)) bits = (bits << 8n) | BigInt(b);
  let rand = '';
  for (let i = 0; i < 16; i++) {
    rand = CROCKFORD[Number(bits & 31n)] + rand;
    bits >>= 5n;
  }
  return time + rand;
}

export const ULID_PATTERN = '[0-9A-HJKMNP-TV-Z]{26}';
export const RULE_ID_RE = new RegExp(`^r_${ULID_PATTERN}$`);
export const ENDPOINT_ID_RE = new RegExp(`^e_${ULID_PATTERN}$`);
export const newRuleId = () => `r_${ulid()}`;
export const newEndpointId = () => `e_${ulid()}`;
