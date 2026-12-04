// S5-F9: webhook payload signatures.
//
//   X-EventPulse-Timestamp: <unix seconds>
//   X-EventPulse-Signature: t=<ts>,v1=<hex HMAC-SHA256(secret, "<ts>.<raw body>")>[,v1=<hex>]
//
// The HMAC key is the whole secret string as UTF-8 ("whsec_..."), exactly as the admin API returned it. During a
// secret rotation the header carries one v1= per secret (current and next), so a receiver holding either verifies.
// The signed bytes are the bytes sent: the body is serialized once and passed as-is to both.
import { createHmac, timingSafeEqual } from 'node:crypto';

export const HEADER_TIMESTAMP = 'x-eventpulse-timestamp';
export const HEADER_SIGNATURE = 'x-eventpulse-signature';
export const SIGNATURE_SCHEME = 'v1';
export const DEFAULT_TOLERANCE_S = 300;

const bytes = (b: string | Uint8Array) => (typeof b === 'string' ? Buffer.from(b, 'utf8') : Buffer.from(b.buffer, b.byteOffset, b.byteLength));

/** hex HMAC-SHA256(secret, ts + "." + rawBody) */
export function computeSignature(secret: string, timestampS: number, rawBody: string | Uint8Array): string {
  return createHmac('sha256', secret).update(`${timestampS}.`).update(bytes(rawBody)).digest('hex');
}

/** The two headers for one delivery, signed with every given secret (1, or 2 during a rotation). */
export function signatureHeaders(secrets: readonly string[], rawBody: string | Uint8Array, nowMs = Date.now()): Record<string, string> {
  if (secrets.length === 0) throw new Error('no signing secret');
  const ts = Math.floor(nowMs / 1000);
  const sigs = secrets.map((s) => `${SIGNATURE_SCHEME}=${computeSignature(s, ts, rawBody)}`);
  return { [HEADER_TIMESTAMP]: String(ts), [HEADER_SIGNATURE]: `t=${ts},${sigs.join(',')}` };
}

export type VerifyResult =
  | { ok: true; timestamp: number; secretIndex: number }
  | { ok: false; reason: 'missing' | 'malformed' | 'no_signature' | 'timestamp_out_of_tolerance' | 'mismatch' };

/** Parse "t=..,v1=..,v1=.." (unknown schemes ignored, so v2 can be added alongside). */
export function parseSignatureHeader(header: string): { t: number; v1: string[] } | null {
  let t: number | null = null;
  const v1: string[] = [];
  for (const part of header.split(',')) {
    const i = part.indexOf('=');
    if (i < 0) return null;
    const k = part.slice(0, i).trim();
    const v = part.slice(i + 1).trim();
    if (k === 't') {
      if (!/^\d{1,12}$/.test(v)) return null;
      t = Number(v);
    } else if (k === SIGNATURE_SCHEME) v1.push(v);
  }
  return t === null ? null : { t, v1 };
}

/**
 * For receivers: verify a delivery. `secrets`: every secret the receiver currently accepts (during its own rollover
 * of a rotated secret: old and new). Rejects a timestamp more than `toleranceS` from now (replays of old captures).
 * Comparison is constant-time.
 */
export function verify(rawBody: string | Uint8Array, header: string | undefined | null, secrets: string | readonly string[], toleranceS = DEFAULT_TOLERANCE_S, nowMs = Date.now()): VerifyResult {
  if (!header) return { ok: false, reason: 'missing' };
  const p = parseSignatureHeader(header);
  if (!p) return { ok: false, reason: 'malformed' };
  if (p.v1.length === 0) return { ok: false, reason: 'no_signature' };
  if (Math.abs(Math.floor(nowMs / 1000) - p.t) > toleranceS) return { ok: false, reason: 'timestamp_out_of_tolerance' };
  const list = typeof secrets === 'string' ? [secrets] : secrets;
  for (let i = 0; i < list.length; i++) {
    const expected = Buffer.from(computeSignature(list[i], p.t, rawBody), 'hex');
    for (const s of p.v1) {
      if (!/^[0-9a-f]{64}$/.test(s)) continue;
      if (timingSafeEqual(expected, Buffer.from(s, 'hex'))) return { ok: true, timestamp: p.t, secretIndex: i };
    }
  }
  return { ok: false, reason: 'mismatch' };
}

/**
 * Which secrets sign right now (S5-F9 rotation). `next` set and its overlap running: both (current first). Overlap
 * over: only `next`, and `promote` = the row should be rewritten (next -> current; done lazily by its reader).
 */
export function signingSecrets(current: string, next: string | null, overlapUntilMs: number | null, nowMs = Date.now()): { secrets: string[]; promote: boolean } {
  if (next === null || overlapUntilMs === null) return { secrets: [current], promote: false };
  if (nowMs < overlapUntilMs) return { secrets: [current, next], promote: false };
  return { secrets: [next], promote: true };
}
