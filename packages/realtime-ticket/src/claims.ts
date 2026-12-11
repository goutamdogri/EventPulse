/** Ticket format prefix and version. */
export const TICKET_PREFIX = 'rt1';

/** Audience of a connect ticket (query-api -> gateway). */
export const AUD_TICKET = 'realtime';
/** Audience of the SSE session cookie (gateway -> gateway, step 5). */
export const AUD_SESSION = 'realtime-session';
export type Audience = typeof AUD_TICKET | typeof AUD_SESSION;

export interface TicketClaims {
  /** Claims version. */
  v: 1;
  /** Tenant id: the ONLY source of the tenant on the realtime path. */
  tid: string;
  /** Unique id: single use (Redis SET NX) for tickets; session id for the SSE cookie. */
  jti: string;
  /** First 16 hex chars of sha256(api key): a key revocation closes the connections the key opened. */
  kh: string;
  /** Issued at, epoch seconds. */
  iat: number;
  /** Expires at, epoch seconds. */
  exp: number;
  aud: Audience;
  /** Key id in the ring that signed it. */
  kid: string;
}
