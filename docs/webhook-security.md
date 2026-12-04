# Webhook security (Stage 5, S5-F9)

Tenants give us a URL and we POST to it from inside our network. Two things follow: we must never be tricked into
calling something internal (SSRF), and a receiver must be able to tell that a request really came from us and was not
changed or replayed. Decision record: [ADR 0020](adr/0020-webhook-security.md). Code: `packages/ssrf-guard`,
`packages/webhook-signing`, `services/admin-api` (registration), `services/notifier` (delivery).

## Checklist

| # | Control | Where | Test |
|---|---------|-------|------|
| 1 | HTTPS only (`WEBHOOK_ALLOW_HTTP=true` for the local sim only) | `validateUrl` | unit URL table |
| 2 | No credentials in the URL, port in `WEBHOOK_ALLOWED_PORTS` (443, 8443) | `validateUrl` | unit URL table |
| 3 | Blocked address ranges, v4 and v6, including addresses hidden inside v6 | `isBlockedIp` | unit IP table |
| 4 | IP literals in every encoding normalized before the check | WHATWG URL parser + `validateUrl` | unit URL table |
| 5 | Internal names refused outright (`localhost`, `*.local`, `*.internal`, single-label) | `validateUrl` | unit URL table |
| 6 | **Every** A / AAAA answer must pass at registration (an unresolvable host is refused) | admin-api `checkDestination` | admin int + `ssrf.e2e-spec` |
| 7 | Checked again **at connect time**, connecting to the address that passed (pinning) | notifier `safeLookup` | unit + e2e rebinding |
| 8 | Redirects: at most `WEBHOOK_MAX_REDIRECTS` (2), every hop re-validated, https → http refused | notifier `Deliverer` | unit + e2e redirect |
| 9 | Time and size limits: connect 2 s, `timeout_ms` across all hops, response read up to 64 KiB | notifier `Deliverer` (9b) | notifier unit |
| 10 | Every block audited (`webhook_security_audit`), counted (`ep_webhook_ssrf_blocked_total{stage,reason}`), logged | admin-api, notifier | admin int + e2e |
| 11 | Every webhook signed (HMAC-SHA256 over timestamp and raw body), with a replay window at the receiver | `packages/webhook-signing` | known-answer vectors, e2e at the sim |
| 12 | Secrets encrypted at rest (AES-256-GCM, `WEBHOOK_SECRET_KEY`), shown once, rotatable with an overlap | admin-api, notifier | admin int + e2e rotation |

## Blocked destinations

IPv4: `0.0.0.0/8`, `10/8`, `100.64/10` (CGNAT), `127/8`, `169.254/16` (link local, with `169.254.169.254` named
`metadata`), `172.16/12`, `192.0.0/24`, `192.0.2/24`, `192.88.99/24`, `192.168/16`, `198.18/15`, `198.51.100/24`,
`203.0.113/24`, `224/4`, `240/4`, `255.255.255.255`.

IPv6: `::` and `::1`, `::/96` (v4-compatible), `fc00::/7`, `fe80::/10`, `fec0::/10`, `ff00::/8`, `2001:db8::/32`,
`100::/64`, `2001::/32` (Teredo), `64:ff9b:1::/48`, and `fd00:ec2::254` (the AWS IMDS v6 address).

Addresses that carry an IPv4 address are unwrapped and the IPv4 address is checked: `::ffff:a.b.c.d` (v4-mapped),
`64:ff9b::/96` (NAT64) and `2002::/16` (6to4). So `::ffff:127.0.0.1` and `64:ff9b::a9fe:a9fe` are blocked as `loopback`
and `metadata`, while `64:ff9b::808:808` (8.8.8.8 through NAT64) passes.

`WEBHOOK_DENY_CIDRS` adds ranges (it always wins). `WEBHOOK_ALLOW_CIDRS` lets ranges through and exists only so local
tests can reach `webhook-sim` on loopback; it, `WEBHOOK_ALLOWED_PORTS=any` and `WEBHOOK_FAKE_DNS` refuse to start
with `NODE_ENV=production`.

IP literals: the WHATWG URL parser normalizes `2130706433`, `0x7f000001`, `0177.0.0.1` and `127.1` to `127.0.0.1`
before the check sees them, so no encoding slips through.

## Three checkpoints

1. **Registration** (`POST` / `PUT .../endpoints`): `validateUrl`, then resolve the host and check every address.
   A block is `400 {error: "blocked_destination", reason, message}`. An unresolvable host is refused too: we will not
   store a URL we cannot judge.
2. **Connect** (every delivery): the notifier's undici Agent resolves through `safeLookup`, which checks every address
   again and hands the socket only addresses that passed. Validation and connection use the same answer, so there is
   no gap between "checked" and "used" for an attacker's DNS to change (DNS rebinding: public at registration,
   `127.0.0.1` a minute later). The stored URL is also re-run through `validateUrl` first, because an IP-literal host
   never reaches a DNS lookup and the policy may be stricter than when the endpoint was registered.
3. **Redirect**: 3xx responses are followed by the notifier, not by undici. Each `Location` goes through
   `validateUrl` (https → http is a `downgrade`) and its connection through `safeLookup` (stage `redirect`). At most
   2 hops; one more is a permanent `too_many_redirects`. The same signed POST is sent to each hop.

A block in the notifier is a **permanent** failure: the action goes to `actions.dlq` with code `ssrf_blocked`, the
breaker is not touched (the endpoint did not answer), and the audit row records the stage, reason and addresses.

## Audit

`webhook_security_audit (id, at, tenant_id, endpoint_id, stage, url, resolved_ips, reason)`. The URL is stored
without its query string (it may carry the receiver's token). Plus `ep_webhook_ssrf_blocked_total{stage,reason}` on
admin-api (`register`) and the notifier (`connect`, `redirect`), and one JSON log line per block
(`msg: "webhook destination blocked"`). A burst of blocks from one tenant is worth an alert: someone is probing.

## Signing

```
X-EventPulse-Timestamp: 1733313600
X-EventPulse-Signature: t=1733313600,v1=<hex HMAC-SHA256(secret, "1733313600." + raw body)>
```

- The key is the whole secret string as UTF-8 (`whsec_...`), as returned by the admin API.
- The body is serialized once; the bytes signed are the bytes sent.
- During a rotation the header carries two `v1=` values (current secret, new secret); a receiver holding either
  verifies. Unknown schemes (`v0=`, a future `v2=`) are ignored by `verify`.
- The timestamp is the notifier's wall clock at the attempt (each retry is signed afresh).

### Verifying (receivers)

```ts
import { verify } from '@eventpulse/webhook-signing';

// rawBody: the request body bytes exactly as received (before any JSON parsing)
const r = verify(rawBody, req.headers['x-eventpulse-signature'], [process.env.EVENTPULSE_WEBHOOK_SECRET], 300);
if (!r.ok) return res.status(401).end(); // r.reason: missing | malformed | no_signature | timestamp_out_of_tolerance | mismatch
```

In any language: split the header on `,`, take `t` and every `v1`; reject if `|now - t| > 300 s`; compute
`hex(HMAC-SHA256(secret, t + "." + rawBody))` and compare it with each `v1` in constant time. Then dedup on
`Idempotency-Key` (see [API contract](api-contract.md#webhooks-s5-f8-s5-f9)).

## Secrets: storage and rotation

- Generated at endpoint creation (`whsec_` + 32 random bytes), returned **once**, stored AES-256-GCM encrypted with
  `WEBHOOK_SECRET_KEY` (format byte, key id, IV, tag, ciphertext; the key id allows rotating the master key later).
  Never in a GET, a log or `config.changed`. The notifier decrypts it itself; a secret that does not decrypt sends the
  action to the DLQ as `secret_unreadable` (nothing unsigned is ever sent).
- `POST /v1/admin/tenants/:t/endpoints/:id/rotate-secret` returns the new secret once and
  `previous_secret_valid_until`. For `WEBHOOK_SECRET_OVERLAP_S` (24 h) both secrets sign. Then only the new one does,
  and the row is folded (`secret_next_enc` → `secret_enc`) lazily by the first notifier that notices. Rotating again
  during an overlap ends it at once: the pending secret becomes current and the oldest is dropped.
- A receiver rolls over by accepting both secrets for a while, switching, then dropping the old one.
