// Close codes and error codes (plan step 1.7). 1000-1015 are RFC 6455 codes; 4000-4999 are ours (the range RFC 6455
// leaves to applications). SSE has no close codes: the same code travels in the last `error` frame before the
// stream ends.

/** Protocol version, sent in the `hello` frame. A breaking change of any frame bumps it. */
export const PROTOCOL_VERSION = 1;

export const CloseCode = {
  /** Normal close (client unsubscribed everything and left, or the server ended a finished session). */
  NORMAL: 1000,
  /** Not sent by the gateway (a drain closes with 1012, step 8); a proxy may send it. Reconnect. */
  GOING_AWAY: 1001,
  /** A client frame larger than the limit. */
  TOO_BIG: 1009,
  /** The server restarts (drain on SIGTERM, step 8): sent at the moment the `goaway` frame announced. Reconnect (resume). */
  SERVICE_RESTART: 1012,
  /** Missing, malformed, expired, replayed or forged ticket / session. Get a new ticket. */
  UNAUTHORIZED: 4001,
  /** Authenticated, but not allowed (tenant disabled, cross-tenant attempt that ends the connection). */
  FORBIDDEN: 4003,
  /** A limit or a policy was broken (frame rate, repeated abuse). Back off before reconnecting. */
  POLICY: 4008,
  /** The client did not read fast enough for too long (backpressure, step 4). Reconnect with backoff, no faster. */
  SLOW: 4009,
  /** The API key the ticket was issued for was revoked. */
  REVOKED: 4010,
  /** The session reached its maximum age: get a new ticket and reconnect (resume applies). */
  REAUTH: 4012,
  /** Repeated protocol errors (malformed frames). */
  PROTOCOL_ERROR: 4400,
} as const;
export type CloseCode = (typeof CloseCode)[keyof typeof CloseCode];

/** `code` of an `{"type":"error"}` frame. */
export const ERROR_CODES = ['bad_request', 'forbidden', 'limit', 'slow', 'reauth', 'resync_limited', 'internal'] as const;
export type ErrorCode = (typeof ERROR_CODES)[number];

/** What a client should do after a close code. The dashboard and the test clients use this one table. */
export type CloseAction = 'reconnect' | 'reconnect_new_ticket' | 'backoff_then_reconnect' | 'stop';

export function closeAction(code: number): CloseAction {
  switch (code) {
    case CloseCode.UNAUTHORIZED:
    case CloseCode.REVOKED:
    case CloseCode.REAUTH:
      return 'reconnect_new_ticket';
    case CloseCode.POLICY:
    case CloseCode.SLOW:
    case CloseCode.TOO_BIG:
    case CloseCode.PROTOCOL_ERROR:
      return 'backoff_then_reconnect';
    case CloseCode.FORBIDDEN:
      return 'stop';
    default:
      return 'reconnect';
  }
}
