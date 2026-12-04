# ADR 0020: Webhook SSRF defence at registration, connect and redirect; HMAC-signed payloads with rotating secrets

- **Status:** Accepted for Stage 5.
- **Date:** 2026-12-04
- **Author:** Goutam Dogri
- **Stage:** 5, requirement S5-F9 (step 10)
- **Affects:** `packages/ssrf-guard` (new), `packages/webhook-signing`, `services/admin-api` (endpoints, rotate-secret),
  `services/notifier` (delivery), `tools/webhook-sim`, migration `0018_webhook_security.sql`,
  [webhook security](../webhook-security.md)

## Context

Webhook URLs come from tenants and are called from inside our network. A URL that points at `169.254.169.254`, a
database on `10.x`, or the notifier's own metrics port turns the notifier into a proxy for whoever registers it.
Checking the URL once at registration is not enough:
- a hostname can resolve differently later (DNS rebinding, or a record the tenant controls changing);
- a receiver can answer with a redirect to an internal address;
- an IP literal can be written in many encodings.

Receivers need to know a request came from us, unchanged, and is not an old capture replayed.

## Options

**Where to check.**
1. **At registration only.** Cheap, but useless against rebinding and redirects.
2. **Resolve and check at send time, then connect by hostname.** There is still a window between our lookup and the
   socket's own lookup, which an attacker's DNS (TTL 0) can win.
3. **Check inside the socket's lookup (pinning).** The address that passed the check is the one the socket connects
   to; there is no second lookup. Plus registration (fast feedback for the tenant) and redirects followed by hand.
4. **An egress proxy** (e.g. Smokescreen) that enforces the policy for every outbound connection. Strongest, and
   language-agnostic, but a new component to run. It is the natural next step if more services make outbound calls.

**Signing.** HMAC-SHA256 with a per-endpoint shared secret (the industry default), or asymmetric signatures (Ed25519,
receivers need only a public key). Asymmetric avoids storing secrets we can decrypt. But HMAC is what receivers'
frameworks already support, and our secrets are encrypted at rest anyway.

## Decision

1. **Option 3, plus registration.** `packages/ssrf-guard`:
   - `validateUrl`: the static rules (scheme, userinfo, internal names, IP literals, port).
   - `resolveAndValidate`: every A / AAAA must pass, one private answer blocks the host.
   - `safeLookup`: a `dns.lookup` for undici's `connect`.

   It runs at three points: admin-api create / update (400 `blocked_destination`); every notifier connection; and
   every redirect hop (followed manually, at most 2, no https → http).
2. **The range table is explicit** (CIDRs with a reason each), not `ipaddr.js`'s range names. v6 forms that carry a v4
   address (mapped, NAT64, 6to4) are unwrapped and the v4 address is judged. Dev escape hatches (`WEBHOOK_ALLOW_CIDRS`,
   `WEBHOOK_ALLOWED_PORTS=any`, `WEBHOOK_FAKE_DNS`) refuse to start in production.
3. **A block in the notifier is permanent** → DLQ `ssrf_blocked`. Retrying cannot make a forbidden address
   allowed; if DNS is fixed, the action can be replayed from the DLQ.
4. **Every block is audited**: a `webhook_security_audit` row, a metric `{stage, reason}` and a log line.
5. **Stripe-style HMAC signatures**: `t=<ts>,v1=<hex>` over `ts + "." + rawBody`. A 300 s tolerance at the receiver
   (`verify`, constant-time); several `v1=` during a rotation.
6. **Rotation with an overlap stored in the row** (`secret_next_enc`, `secret_overlap_until`). The end time is fixed
   by admin-api, so the notifier needs no copy of `WEBHOOK_SECRET_OVERLAP_S`. The old secret is dropped lazily, by the
   first reader after the overlap: no job to schedule.

## Consequences

- Rebinding is closed at the socket. The e2e test resolves a host to a public address at registration and to
  `127.0.0.1` in the notifier; the connection is refused before any byte is sent.
- Redirects now work (9b refused them all), within the same rules.
- `safeLookup` only covers connections that go through a DNS lookup. IP-literal hosts skip it, so the notifier
  re-validates the stored URL before every delivery. Any other outbound client must use the same guard, or an egress
  proxy (option 4) must back it up.
- Blocking unresolvable hosts at registration means a tenant cannot register a URL before its DNS exists.
- An HMAC secret is a shared secret: we can decrypt it, so a leak of the master key compromises every endpoint's
  signatures. The master key is the one secret to guard; the key id in each ciphertext lets it be rotated.
- A rotation ends after 24 h whether or not the receiver switched: a receiver that never updated starts failing
  verification and should alert on it.
