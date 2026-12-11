// Sign and verify realtime tickets and session tokens (plan step 1.2).
//
//   token = "rt1." + base64url(JSON claims) + "." + base64url(HMAC-SHA256(key[kid], "rt1." + base64url(claims)))
//
// The kid is inside the signed claims, and is read before verification only to pick the key; an unknown kid fails.
// The comparison is constant time. Expiry is checked against `exp` (exclusive), `iat` may be at most `skewS` in the
// future (clock skew between query-api and the gateway).

import { createHmac, randomUUID, timingSafeEqual } from 'node:crypto';
import { AUD_TICKET, TICKET_PREFIX } from './claims.js';
import type { Audience, TicketClaims } from './claims.js';
import type { KeyRing } from './keyring.js';

/** Longest token accepted: a bound on what a client can make us parse and hash. */
export const MAX_TOKEN_LENGTH = 1024;

export type VerifyFailure = 'malformed' | 'bad_signature' | 'unknown_kid' | 'expired' | 'not_yet_valid' | 'wrong_audience';
export type VerifyResult = { ok: true; claims: TicketClaims } | { ok: false; reason: VerifyFailure };

const TENANT = /^[\x21-\x7e]{1,128}$/;
const KH = /^[0-9a-f]{16}$/;
const JTI = /^[A-Za-z0-9_-]{8,64}$/;

const b64u = (b: Buffer | string) => Buffer.from(b).toString('base64url');
const mac = (key: Uint8Array, data: string) => createHmac('sha256', key).update(data, 'utf8').digest();

export interface SignInput {
  tenant: string;
  /** First 16 hex chars of sha256(api key) (`keyHashPrefix`). */
  kh: string;
  ttlS: number;
  aud?: Audience;
  /** Default: a random UUID. The SSE cookie passes its session id. */
  jti?: string;
  /** Epoch seconds; default now. */
  now?: number;
}

/** The `kh` claim from a full sha256 hex key hash (packages/tenant-auth hashKey). */
export const keyHashPrefix = (keyHashHex: string) => keyHashHex.slice(0, 16);

export function signTicket(ring: KeyRing, input: SignInput): { token: string; claims: TicketClaims } {
  const iat = input.now ?? Math.floor(Date.now() / 1000);
  const claims: TicketClaims = { v: 1, tid: input.tenant, jti: input.jti ?? randomUUID(), kh: input.kh, iat, exp: iat + input.ttlS, aud: input.aud ?? AUD_TICKET, kid: ring.current };
  if (!TENANT.test(claims.tid)) throw new Error('signTicket: bad tenant id');
  if (!KH.test(claims.kh)) throw new Error('signTicket: kh must be 16 lowercase hex chars');
  if (!JTI.test(claims.jti)) throw new Error('signTicket: bad jti');
  if (!(input.ttlS > 0)) throw new Error('signTicket: ttlS must be > 0');
  const body = `${TICKET_PREFIX}.${b64u(JSON.stringify(claims))}`;
  const token = `${body}.${b64u(mac(ring.keys.get(ring.current)!, body))}`;
  return { token, claims };
}

/** Never throws on client input: every failure is a reason. */
export function verifyTicket(ring: KeyRing, token: unknown, opts: { aud?: Audience; now?: number; skewS?: number } = {}): VerifyResult {
  const fail = (reason: VerifyFailure): VerifyResult => ({ ok: false, reason });
  if (typeof token !== 'string' || token.length === 0 || token.length > MAX_TOKEN_LENGTH) return fail('malformed');
  const parts = token.split('.');
  if (parts.length !== 3 || parts[0] !== TICKET_PREFIX || !/^[A-Za-z0-9_-]+$/.test(parts[1]) || !/^[A-Za-z0-9_-]+$/.test(parts[2])) return fail('malformed');
  let claims: TicketClaims;
  try {
    claims = JSON.parse(Buffer.from(parts[1], 'base64url').toString('utf8'));
  } catch {
    return fail('malformed');
  }
  if (!isClaims(claims)) return fail('malformed');
  const key = ring.keys.get(claims.kid);
  if (!key) return fail('unknown_kid');
  const expected = mac(key, `${parts[0]}.${parts[1]}`);
  const given = Buffer.from(parts[2], 'base64url');
  if (given.length !== expected.length || !timingSafeEqual(given, expected)) return fail('bad_signature');
  if (claims.aud !== (opts.aud ?? AUD_TICKET)) return fail('wrong_audience');
  const now = opts.now ?? Math.floor(Date.now() / 1000);
  if (claims.iat > now + (opts.skewS ?? 5)) return fail('not_yet_valid');
  if (now >= claims.exp) return fail('expired');
  return { ok: true, claims };
}

function isClaims(c: any): c is TicketClaims {
  return (
    c !== null &&
    typeof c === 'object' &&
    !Array.isArray(c) &&
    c.v === 1 &&
    typeof c.tid === 'string' &&
    TENANT.test(c.tid) &&
    typeof c.jti === 'string' &&
    JTI.test(c.jti) &&
    typeof c.kh === 'string' &&
    KH.test(c.kh) &&
    Number.isInteger(c.iat) &&
    Number.isInteger(c.exp) &&
    c.exp > c.iat &&
    typeof c.aud === 'string' &&
    typeof c.kid === 'string'
  );
}
