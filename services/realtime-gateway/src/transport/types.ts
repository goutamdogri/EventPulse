// The only boundary between the transport-neutral core and WebSocket / SSE (plan step 2.5). Fixed here (step 1) so
// later steps never touch the transports: they hand already-serialized frames to send().

export type TransportKind = 'ws' | 'sse';

export interface Transport {
  readonly kind: TransportKind;
  /** One serialized server frame (JSON text). `id`: SSE event id (step 5), ignored by WS. */
  send(frame: string, id?: string): void;
  /** Bytes queued for this client and not yet written to the socket (backpressure, step 4). */
  bufferedBytes(): number;
  /** WS: close frame with code and reason. SSE: a final `error` event carrying the code, then the stream ends. */
  close(code: number, reason: string): void;
  /** Abrupt end without a close handshake (dead peer, hard buffer cap). */
  terminate(): void;
  /** WS: protocol-level ping. SSE: a comment line. Both keep proxies from closing an idle connection. */
  heartbeat(): void;
}
