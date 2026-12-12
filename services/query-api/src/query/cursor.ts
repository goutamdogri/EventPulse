// The keyset cursor of GET /v1/events (S4-F8): opaque to the client, tamper-proof.
//
//   payload   { v: 1, f: from, t: to, ty: types, ts: occurred_at ms, id: event_id } of the LAST row of the page, plus
//             the query it belongs to (a cursor cannot be replayed against another range or type filter)
//   token     base64url(payload JSON) "." base64url(HMAC-SHA256(CURSOR_SECRET, payload))
// A changed byte, a cursor of another deployment (other secret) or garbage: 400. A cursor holds no tenant: it is only
// ever used with the tenant of the request's key, so a leaked cursor reveals a position, never data.

import { createHmac, timingSafeEqual } from 'node:crypto';
import { BadRequest } from './range.js';

export interface CursorState {
  from: number;
  to: number;
  types: string[];
  afterTs: number;
  afterId: string;
}

const b64 = (b: Buffer) => b.toString('base64url');

export class CursorCodec {
  constructor(private readonly secret: string) {
    if (secret.length < 16) throw new Error('CURSOR_SECRET must be at least 16 characters');
  }

  private mac(payload: string) {
    return createHmac('sha256', this.secret).update(payload).digest();
  }

  encode(s: CursorState): string {
    const payload = b64(Buffer.from(JSON.stringify({ v: 1, f: s.from, t: s.to, ty: s.types, ts: s.afterTs, id: s.afterId })));
    return `${payload}.${b64(this.mac(payload))}`;
  }

  decode(token: string): CursorState {
    const bad = () => new BadRequest('invalid cursor');
    if (token.length > 2048) throw bad();
    const [payload, sig, extra] = token.split('.');
    if (!payload || !sig || extra !== undefined) throw bad();
    const want = this.mac(payload);
    const got = Buffer.from(sig, 'base64url');
    if (got.length !== want.length || !timingSafeEqual(got, want)) throw bad();
    let j: any;
    try {
      j = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
    } catch {
      throw bad();
    }
    if (j?.v !== 1 || ![j.f, j.t, j.ts].every(Number.isFinite) || !Array.isArray(j.ty) || typeof j.id !== 'string') throw bad();
    return { from: j.f, to: j.t, types: j.ty, afterTs: j.ts, afterId: j.id };
  }

  /** Stage 9: any JSON object under `kind` (GET /v1/alerts/history), same token format and checks. */
  encodeObject(kind: string, o: Record<string, unknown>): string {
    const payload = b64(Buffer.from(JSON.stringify({ v: 1, k: kind, o })));
    return `${payload}.${b64(this.mac(payload))}`;
  }

  decodeObject(kind: string, token: string): Record<string, unknown> {
    const bad = () => new BadRequest('invalid cursor');
    if (token.length > 2048) throw bad();
    const [payload, sig, extra] = token.split('.');
    if (!payload || !sig || extra !== undefined) throw bad();
    const want = this.mac(payload);
    const got = Buffer.from(sig, 'base64url');
    if (got.length !== want.length || !timingSafeEqual(got, want)) throw bad();
    let j: any;
    try {
      j = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
    } catch {
      throw bad();
    }
    if (j?.v !== 1 || j.k !== kind || typeof j.o !== 'object' || j.o === null) throw bad();
    return j.o;
  }
}
