// Protocol limits a client can rely on (the gateway enforces them; its env can only make them stricter).

/** Largest client frame in bytes (WebSocket `maxPayload`). Larger frames close the connection with 1009. */
export const MAX_CLIENT_FRAME_BYTES = 4096;
/** Subscription ids: 1-32 characters, safe to embed in a JSON string without escaping (serialize-once, step 9). */
export const SUB_ID_PATTERN = /^[A-Za-z0-9_-]{1,32}$/;
/** Event types per subscription (or "*", step 7). */
export const MAX_TYPES_PER_SUB = 50;
/** Server maximum update rate per subscription, frames per second (env GW_RATE_HZ may lower it). */
export const DEFAULT_RATE_HZ = 4;
/** Default heartbeat interval; the actual value is in the `hello` frame. No frame for 2x this = offline. */
export const DEFAULT_HEARTBEAT_MS = 15_000;
