// Webhook endpoint secrets (S5-F6 creates them, S5-F9 signs with them).
//
//   generateSecret()      "whsec_" + 32 random bytes, base64url. Returned to the admin ONCE (create / rotate).
//   encryptSecret()       AES-256-GCM with the master key WEBHOOK_SECRET_KEY, stored in webhook_endpoints.secret_enc:
//                         [format 0x01][key id: 1 byte][iv: 12 bytes][auth tag: 16 bytes][ciphertext]
//                         A fresh random IV per encryption; the tag makes any tampering (or the wrong key) fail loudly.
//   decryptSecret()       the notifier's side (step 9b/10).
//
// The master key is 32 bytes given as base64 (44 chars) or hex (64 chars). Key id 1 for now: rotating the master key
// later adds id 2 and re-encrypts lazily, without a format change.
import { createCipheriv, createDecipheriv, randomBytes } from 'node:crypto';

export const SECRET_PREFIX = 'whsec_';
const FORMAT = 0x01;
const IV_LEN = 12;
const TAG_LEN = 16;
const HEADER = 2 + IV_LEN + TAG_LEN;

export interface MasterKey {
  id: number;
  key: Buffer;
}

export class BadMasterKeyError extends Error {
  readonly name = 'BadMasterKeyError';
}

export class SecretDecryptError extends Error {
  readonly name = 'SecretDecryptError';
}

export function generateSecret(): string {
  return SECRET_PREFIX + randomBytes(32).toString('base64url');
}

/** WEBHOOK_SECRET_KEY -> 32-byte key. Throws BadMasterKeyError (never echoes the value). */
export function parseMasterKey(raw: string | undefined, id = 1): MasterKey {
  const s = (raw ?? '').trim();
  let key: Buffer | undefined;
  if (/^[0-9a-fA-F]{64}$/.test(s)) key = Buffer.from(s, 'hex');
  else if (/^[A-Za-z0-9+/_-]{43}=?$/.test(s)) key = Buffer.from(s.replace(/-/g, '+').replace(/_/g, '/'), 'base64');
  if (!key || key.length !== 32) throw new BadMasterKeyError('WEBHOOK_SECRET_KEY must be 32 bytes as base64 (44 chars) or hex (64 chars); generate one with: openssl rand -base64 32');
  if (!Number.isInteger(id) || id < 1 || id > 255) throw new BadMasterKeyError('master key id must be 1-255');
  return { id, key };
}

export function encryptSecret(secret: string, mk: MasterKey): Buffer {
  const iv = randomBytes(IV_LEN);
  const c = createCipheriv('aes-256-gcm', mk.key, iv);
  const ct = Buffer.concat([c.update(secret, 'utf8'), c.final()]);
  return Buffer.concat([Buffer.from([FORMAT, mk.id]), iv, c.getAuthTag(), ct]);
}

/** keys: every master key that may have encrypted stored secrets, by id. */
export function decryptSecret(blob: Buffer, keys: MasterKey | readonly MasterKey[]): string {
  if (blob.length <= HEADER || blob[0] !== FORMAT) throw new SecretDecryptError('unknown secret format');
  const id = blob[1];
  const mk = (Array.isArray(keys) ? keys : [keys as MasterKey]).find((k) => k.id === id);
  if (!mk) throw new SecretDecryptError(`no master key with id ${id}`);
  const d = createDecipheriv('aes-256-gcm', mk.key, blob.subarray(2, 2 + IV_LEN));
  d.setAuthTag(blob.subarray(2 + IV_LEN, HEADER));
  try {
    return Buffer.concat([d.update(blob.subarray(HEADER)), d.final()]).toString('utf8');
  } catch {
    throw new SecretDecryptError('secret does not decrypt (wrong master key or tampered value)');
  }
}
