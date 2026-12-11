// @eventpulse/realtime-ticket (Stage 9, S9-F5). docs/plans/stage-9-server-build-plan.md, step 1.2.
//
//   ticket   rt1.<base64url(JSON claims)>.<base64url(HMAC-SHA256(key, "rt1." + payload))>
//   claims   { v, tid (tenant), jti, kh (key-hash prefix), iat, exp, aud, kid }
//   keys     REALTIME_TICKET_KEYS=kid1:<base64 secret>,kid0:<base64 secret>   first = signing key, all verify
//
// Step 0: the claim types and the key ring (both services validate it at startup). sign / verify: step 1.

export * from './keyring.js';
export * from './claims.js';
