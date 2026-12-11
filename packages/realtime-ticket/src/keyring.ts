// The HMAC key ring, from REALTIME_TICKET_KEYS=kid1:<base64 secret>,kid0:<base64 secret>.
// The first key signs; every key verifies (rotation: add the new key first, keep the old one until the longest-lived
// token it signed has expired: 15 min for the SSE cookie). Secrets must be at least 32 bytes.

export const MIN_SECRET_BYTES = 32;
const KID = /^[A-Za-z0-9_-]{1,16}$/;

export interface KeyRing {
  /** kid of the signing key. */
  readonly current: string;
  readonly keys: ReadonlyMap<string, Uint8Array>;
}

export class KeyRingError extends Error {
  readonly name = 'KeyRingError';
}

/** Never put the secret in an error message: only the kid and the position. */
export function parseKeyRing(spec: string | undefined, envName = 'REALTIME_TICKET_KEYS'): KeyRing {
  const entries = (spec ?? '').split(',').map((s) => s.trim()).filter(Boolean);
  if (entries.length === 0) throw new KeyRingError(`${envName} is required (kid:<base64 secret>[,kid:<base64 secret>...])`);
  const keys = new Map<string, Uint8Array>();
  entries.forEach((entry, i) => {
    const sep = entry.indexOf(':');
    const kid = sep > 0 ? entry.slice(0, sep) : '';
    const b64 = sep > 0 ? entry.slice(sep + 1) : '';
    if (!KID.test(kid)) throw new KeyRingError(`${envName}: entry ${i + 1} has no valid kid (1-16 of A-Z a-z 0-9 _ -)`);
    if (keys.has(kid)) throw new KeyRingError(`${envName}: duplicate kid "${kid}"`);
    if (!/^[A-Za-z0-9+/_-]+=*$/.test(b64)) throw new KeyRingError(`${envName}: secret of kid "${kid}" is not base64`);
    const secret = Buffer.from(b64, 'base64');
    if (secret.length < MIN_SECRET_BYTES) throw new KeyRingError(`${envName}: secret of kid "${kid}" is ${secret.length} bytes, needs >= ${MIN_SECRET_BYTES}`);
    keys.set(kid, new Uint8Array(secret));
  });
  return { current: entries[0].slice(0, entries[0].indexOf(':')), keys };
}
