# ADR 0028: Realtime authentication by signed, single-use tickets

- **Status:** Accepted for Stage 9.
- **Date:** 2026-12-11
- **Author:** Goutam Dogri
- **Stage:** 9, step 1 (S9-F5)
- **Affects:** `services/query-api` (`POST /v1/realtime/ticket`), `services/realtime-gateway` (handshake, revocation),
  [`packages/realtime-ticket`](../../packages/realtime-ticket/src/index.ts),
  [realtime protocol](../realtime-protocol.md) §3

## Context

A browser opens a long-lived stream (WebSocket or SSE) to the realtime gateway and must only ever receive its own
tenant's data. Tenants authenticate to the HTTP APIs with an API key in `Authorization: Bearer`. That does not carry
over to streams:

- The browser WebSocket API cannot set headers, and EventSource cannot either. Whatever authenticates the stream
  travels in the URL (or a cookie), and URLs end up in proxy logs, browser history and `Referer`.
- A long-lived API key in a URL is a leak waiting to happen; a dashboard should not hold the tenant's ingest key
  in page JavaScript longer than one request anyway.
- The gateway is a separate service (its own scaling, its own failure modes). Calling query-api or Postgres on every
  handshake would make a reconnect storm after a gateway restart a database storm too.
- Connections live for minutes to hours. Whatever is checked at the handshake can become false later (the key is
  revoked).

## Options

| | Signed stateless ticket + Redis single use (chosen) | Opaque ticket stored in Redis | Cookie only (session cookie set by query-api) |
| --- | --- | --- | --- |
| Handshake cost | HMAC verify (µs) + one `SET NX` | one `GET` + `DEL` (must be atomic: Lua or `GETDEL`) | cookie verify; no single use |
| Who can verify | any holder of the key ring, no lookup to learn the tenant | only with Redis | any holder of the key |
| Redis down | policy: refuse new connections (default) or accept unchecked | no connections at all, no choice | unaffected |
| Leak in a URL / log | useless after 30 s or after first use | useless after first use | n/a (not in URLs), but CSRF and cross-site rules apply |
| Works for WS and SSE from another origin | yes | yes | needs same-site or credentialed CORS; WS ignores CORS (Origin check only) |
| Revocation of a live connection | no (checked once): needs an event | no (checked once): needs an event | no: needs an event |

## Decision

1. **query-api issues tickets.** `POST /v1/realtime/ticket` with the tenant API key (the existing `ApiKeyGuard`)
   returns `rt1.<base64url(claims)>.<base64url(HMAC-SHA256)>`, claims `{v, tid, jti, kh, iat, exp, aud:"realtime",
   kid}`, valid 30 s (`TICKET_TTL_S`). query-api already authenticates keys through the Stage 5 cache, so the ticket
   costs no new lookup path. `kh` is the first 16 hex characters of sha256(key): enough to match a revocation, not
   enough to identify the key.
2. **The gateway verifies statelessly, then enforces single use in the main Redis** with `SET rt:jti:{jti} 1 NX PX`
   (TTL = remaining lifetime + skew), shared by every gateway instance. A leaked ticket is worth at most one
   connection, within 30 s.
3. **Key ring with rotation.** `REALTIME_TICKET_KEYS=kid:secret,...` (secrets ≥ 32 bytes). The first key signs, all
   verify; rotation = add a new key in front on every node, wait one TTL, drop the old one. The same ring signs the
   SSE session cookie later (audience `realtime-session`, step 5), so a ticket and a cookie are never interchangeable.
4. **Failure policy when Redis does not answer: closed by default** (`TICKET_REPLAY_POLICY=closed`): new handshakes
   get `503 redis_down` and `/readyz` is 503, open connections keep working. `open` accepts without the check and
   counts it (`ep_gw_replay_open_total`). A timed-out `SET` may still run on Redis later, so a 503 can spend the
   ticket: the client always fetches a new ticket after a 503.
5. **Tenant from the ticket only.** The session's tenant is the verified `tid`. Any `tenant`, `tenant_id`,
   `tenantId` or `tid` field anywhere in a client frame (or SSE `subs`) is refused as `forbidden` and counted; a grep
   test fails the build if gateway code ever reads one.
6. **Revocation is pushed, not polled.** admin-api's key revocation already emits `config.changed {kind: api_key,
   deleted: true, entity_id: <sha256>}`. Each gateway node consumes it with its own group and closes the matching
   sessions with `4010`. Sessions also have a maximum age (`GW_MAX_SESSION_AGE_MS`, 1 h, `4012 reauth`) so nothing
   authenticated lives forever if an event is missed.
7. **Cheap checks first.** Draining, node cap, Origin, per-IP rate, signature, reserved tenant, per-tenant rate and
   cap all run locally before the one Redis call, so floods of garbage or of refused clients cost no Redis traffic.

## Consequences

- The ticket is in the URL. Acceptable because it is short-lived, single use, carries no key material and is
  rejected after its first use; gateway logs record only the result and the tenant, never the ticket.
- The key ring is a shared secret between query-api and every gateway node (a Kubernetes secret mounted in both,
  Stage 7). Leaking it lets an attacker mint tickets for any tenant; rotation is the response.
- Redis is on the connect path. With the default policy a Redis outage stops new connections (fail closed); existing
  streams keep flowing. Measured locally: refusal is immediate (`REDIS_COMMAND_TIMEOUT_MS`, 50 ms budget).
- Revocation latency = outbox relay + Kafka + the gateway's consumer: well under a second locally (the integration
  test revokes and sees `4010` on WS and SSE within its 160 ms run). If the listener is down, `/readyz` is 503, and the
  session age bounds the exposure.
- Stage 6 has no "tenant disabled" event; when one exists, the same listener closes the tenant's sessions with `4003`.
- Rate limits stack: ticket issuance per tenant (Redis, shared: 2/s, burst 10) bounds how fast any tenant can open
  connections across all nodes; per-node connect rates per IP and per tenant, and the per-tenant connection cap,
  protect each node.
